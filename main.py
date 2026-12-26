"""RupeeQ: WhatsApp reminder, service notice, and payment reconciliation service."""

import asyncio
import csv
import io
import os
import re
import sqlite3
import time
import uuid
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

import httpx
from fastapi import (
    BackgroundTasks,
    Depends,
    FastAPI,
    File,
    Form,
    HTTPException,
    Request,
    UploadFile,
)
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware

from meta_auth import router as meta_auth_router

ROOT = Path(__file__).resolve().parent
STATIC_DIR = ROOT / "static"
TEMPLATES_DIR = ROOT / "templates"
STATIC_DIR.mkdir(parents=True, exist_ok=True)
TEMPLATES_DIR.mkdir(parents=True, exist_ok=True)

DB_PATH = os.getenv("DATABASE_PATH", str(ROOT / "rupeeq.db"))
ENV = os.getenv("ENVIRONMENT", "development").lower()
MOCK_WHATSAPP = os.getenv("MOCK_WHATSAPP", "true").lower() == "true"
GRAPH_VERSION = os.getenv("META_GRAPH_VERSION", "v27.0")
API_URL = f"https://graph.facebook.com/{GRAPH_VERSION}"
DEFAULT_TEMPLATE_NAME = os.getenv("WHATSAPP_TEMPLATE_NAME", "rupeeq_business_update")
DEFAULT_TEMPLATE_LANGUAGE = os.getenv("WHATSAPP_TEMPLATE_LANGUAGE", "en")
RESPONSE_COLLECTION_DAYS = max(1, int(os.getenv("RESPONSE_COLLECTION_DAYS", "3")))
DATA_RETENTION_DAYS = int(os.getenv("DATA_RETENTION_DAYS", str(RESPONSE_COLLECTION_DAYS)))
MAX_UPLOAD_BYTES = 2_000_000
TEMPLATES = Jinja2Templates(directory=str(TEMPLATES_DIR))

SECRET_KEY = os.getenv("APP_SECRET_KEY")
if not SECRET_KEY:
    if ENV == "production":
        raise RuntimeError("APP_SECRET_KEY must be set in production")
    SECRET_KEY = "local-only-change-this-secret"

if ENV == "production":
    if not os.getenv("META_APP_SECRET"):
        raise RuntimeError("META_APP_SECRET must be set in production")
    if not os.getenv("PAYMENT_WEBHOOK_SECRET"):
        raise RuntimeError("PAYMENT_WEBHOOK_SECRET must be set in production")
    if not MOCK_WHATSAPP:
        for req_var in ("WHATSAPP_PHONE_NUMBER_ID", "WHATSAPP_ACCESS_TOKEN"):
            if not os.getenv(req_var):
                raise RuntimeError(f"{req_var} must be set when MOCK_WHATSAPP=false")

app = FastAPI(title="RupeeQ", docs_url=None if ENV == "production" else "/docs")
app.add_middleware(
    SessionMiddleware,
    secret_key=SECRET_KEY,
    same_site="lax",
    https_only=ENV == "production",
    max_age=43200,
)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
app.include_router(meta_auth_router)

PHONE_RE = re.compile(r"(?<!\d)(?:\+?91[\s-]*)?([6-9](?:[\s-]*\d){9})(?!\d)")
AMOUNT_RE = re.compile(r"(?<!\d)(?:₹\s*)?(\d{1,3}(?:,\d{3})+|\d+)(?:\.\d{1,2})?(?!\d)")
UPI_RE = re.compile(r"[A-Za-z0-9._-]{2,128}@[A-Za-z0-9.-]{2,64}")
ALLOWED_INDUSTRIES = {"general", "banking", "healthcare", "accounting", "manufacturing"}
ALLOWED_FREQUENCIES = {"one-time", "monthly", "6-monthly"}
SEND_SEMAPHORE = asyncio.Semaphore(8)
_LAST_PURGE_TS = 0.0


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def db() -> sqlite3.Connection:
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def purge_expired_data(retention_days: int = DATA_RETENTION_DAYS) -> None:
    global _LAST_PURGE_TS
    if retention_days <= 0:
        return
    cutoff = (datetime.now(timezone.utc) - timedelta(days=retention_days)).isoformat(timespec="seconds")
    with closing(db()) as conn:
        conn.execute("DELETE FROM batches WHERE created_at < ?", (cutoff,))
        conn.execute("DELETE FROM webhook_logs WHERE processed_at < ?", (cutoff,))
        conn.commit()
    _LAST_PURGE_TS = time.monotonic()


def maybe_purge_expired_data(min_interval_seconds: float = 300.0) -> None:
    if (time.monotonic() - _LAST_PURGE_TS) >= min_interval_seconds:
        purge_expired_data()


def _ensure_marked_paid_constraint(conn: sqlite3.Connection) -> None:
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='debtors'"
    ).fetchone()
    if not row or not row[0] or "MARKED_PAID" in row[0]:
        return
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.executescript(
        """
        CREATE TABLE debtors_new (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_id INTEGER NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
            name TEXT NOT NULL,
            phone_e164 TEXT NOT NULL,
            amount REAL,
            message_kind TEXT NOT NULL DEFAULT 'payment' CHECK (message_kind IN ('payment','service')),
            frequency TEXT NOT NULL CHECK (frequency IN ('one-time','monthly','6-monthly')),
            payment_ref_id TEXT NOT NULL UNIQUE,
            status TEXT NOT NULL DEFAULT 'PENDING_SEND' CHECK (status IN ('PENDING_SEND','SENT','SERVICE_SENT','DELIVERED','READ','CLAIMED_PAID','MARKED_PAID','VERIFIED_PAID','FAILED')),
            wamid TEXT UNIQUE,
            last_error TEXT,
            updated_at TEXT NOT NULL,
            verified_at TEXT,
            verification_source TEXT
        );
        INSERT INTO debtors_new (
            id, batch_id, name, phone_e164, amount, message_kind, frequency,
            payment_ref_id, status, wamid, last_error, updated_at, verified_at, verification_source
        )
        SELECT
            id, batch_id, name, phone_e164, amount, message_kind, frequency,
            payment_ref_id, status, wamid, last_error, updated_at, verified_at, verification_source
        FROM debtors;
        DROP TABLE debtors;
        ALTER TABLE debtors_new RENAME TO debtors;
        CREATE INDEX IF NOT EXISTS idx_debtors_batch ON debtors(batch_id);
        CREATE INDEX IF NOT EXISTS idx_debtors_phone ON debtors(phone_e164);
        """
    )
    conn.execute("PRAGMA foreign_keys = ON")


def init_db() -> None:
    with closing(db()) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS batches (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                submitter_phone TEXT NOT NULL,
                total_count INTEGER NOT NULL,
                owner_meta_id TEXT,
                sender_name TEXT,
                upi_id TEXT,
                photo_url TEXT,
                industry TEXT NOT NULL DEFAULT 'general',
                template_name TEXT,
                template_language TEXT NOT NULL DEFAULT 'en'
            );
            CREATE TABLE IF NOT EXISTS debtors (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id INTEGER NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
                name TEXT NOT NULL,
                phone_e164 TEXT NOT NULL,
                amount REAL,
                message_kind TEXT NOT NULL DEFAULT 'payment' CHECK (message_kind IN ('payment','service')),
                frequency TEXT NOT NULL CHECK (frequency IN ('one-time','monthly','6-monthly')),
                payment_ref_id TEXT NOT NULL UNIQUE,
                status TEXT NOT NULL DEFAULT 'PENDING_SEND' CHECK (status IN ('PENDING_SEND','SENT','SERVICE_SENT','DELIVERED','READ','CLAIMED_PAID','MARKED_PAID','VERIFIED_PAID','FAILED')),
                wamid TEXT UNIQUE,
                last_error TEXT,
                updated_at TEXT NOT NULL,
                verified_at TEXT,
                verification_source TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_debtors_batch ON debtors(batch_id);
            CREATE INDEX IF NOT EXISTS idx_debtors_phone ON debtors(phone_e164);
            CREATE TABLE IF NOT EXISTS webhook_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                payload_json TEXT NOT NULL,
                processed_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS deletion_requests (
                confirmation_code TEXT PRIMARY KEY,
                owner_meta_id TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'COMPLETED',
                requested_at TEXT NOT NULL,
                completed_at TEXT
            );
            """
        )
        batch_cols = {row[1] for row in conn.execute("PRAGMA table_info(batches)")}
        for col, ddl in (
            ("owner_meta_id", "ALTER TABLE batches ADD COLUMN owner_meta_id TEXT"),
            ("sender_name", "ALTER TABLE batches ADD COLUMN sender_name TEXT"),
            ("upi_id", "ALTER TABLE batches ADD COLUMN upi_id TEXT"),
            ("photo_url", "ALTER TABLE batches ADD COLUMN photo_url TEXT"),
            ("industry", "ALTER TABLE batches ADD COLUMN industry TEXT NOT NULL DEFAULT 'general'"),
            ("template_name", "ALTER TABLE batches ADD COLUMN template_name TEXT"),
            ("template_language", "ALTER TABLE batches ADD COLUMN template_language TEXT NOT NULL DEFAULT 'en'"),
        ):
            if col not in batch_cols:
                conn.execute(ddl)

        debtor_cols = {row[1] for row in conn.execute("PRAGMA table_info(debtors)")}
        for col, ddl in (
            ("message_kind", "ALTER TABLE debtors ADD COLUMN message_kind TEXT NOT NULL DEFAULT 'payment'"),
            ("last_error", "ALTER TABLE debtors ADD COLUMN last_error TEXT"),
            ("verified_at", "ALTER TABLE debtors ADD COLUMN verified_at TEXT"),
            ("verification_source", "ALTER TABLE debtors ADD COLUMN verification_source TEXT"),
        ):
            if col not in debtor_cols:
                conn.execute(ddl)

        _ensure_marked_paid_constraint(conn)
        conn.commit()
    purge_expired_data()


init_db()


def normalize_phone(raw: str) -> str:
    digits = re.sub(r"\D", "", raw)
    if len(digits) == 10 and digits[0] in "6789":
        return "91" + digits
    if len(digits) == 12 and digits.startswith("91") and digits[2] in "6789":
        return digits
    raise ValueError("Use a valid Indian 10-digit mobile number")


def parse_rows(text: str):
    parsed, errors, seen = [], [], set()
    for line_no, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line:
            continue
        phone_match = PHONE_RE.search(line)
        if not phone_match:
            if line_no == 1 and re.search(r"name|phone|amount", line, re.I):
                continue
            errors.append(f"Line {line_no}: no valid Indian mobile number")
            continue
        phone = normalize_phone(phone_match.group(0))
        remainder = line[: phone_match.start()] + " " + line[phone_match.end() :]

        amount: float | None = None
        message_kind = "service"
        amount_match = AMOUNT_RE.search(remainder)
        if amount_match:
            try:
                amount_text = amount_match.group(0).replace("₹", "").replace(",", "").strip()
                dec = Decimal(amount_text)
                if not dec.is_finite() or dec <= 0 or dec > Decimal("100000000"):
                    raise InvalidOperation
                amount = float(dec)
                message_kind = "payment"
            except InvalidOperation:
                errors.append(f"Line {line_no}: amount must be greater than zero")
                continue
            name_part = remainder[: amount_match.start()] + " " + remainder[amount_match.end() :]
        else:
            name_part = remainder

        name = re.sub(r"[,;|\t]+", " ", name_part).strip(" -:")
        name = re.sub(r"\s+", " ", name)
        if not name:
            errors.append(f"Line {line_no}: name is required")
            continue
        if phone in seen:
            errors.append(f"Line {line_no}: duplicate phone number in this upload")
            continue
        seen.add(phone)
        parsed.append(
            {
                "name": name[:120],
                "phone_e164": phone,
                "amount": amount,
                "message_kind": message_kind,
            }
        )
    return parsed, errors


def _lines_from_spreadsheet(raw: bytes, ext: str) -> str:
    if ext == ".xlsx":
        try:
            import openpyxl
        except ImportError as exc:
            raise HTTPException(501, "Excel (.xlsx) support requires openpyxl") from exc
        wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
        ws = wb.active
        lines = [
            ", ".join(str(c).strip() for c in row if c is not None and str(c).strip() != "")
            for row in ws.iter_rows(values_only=True)
        ]
        return "\n".join(line for line in lines if line)
    if ext == ".xls":
        try:
            import xlrd
        except ImportError as exc:
            raise HTTPException(501, "Legacy Excel (.xls) support requires xlrd") from exc
        book = xlrd.open_workbook(file_contents=raw)
        sheet = book.sheet_by_index(0)
        lines = []
        for r in range(sheet.nrows):
            cells = [
                str(sheet.cell_value(r, c)).strip()
                for c in range(sheet.ncols)
                if str(sheet.cell_value(r, c)).strip()
            ]
            if cells:
                lines.append(", ".join(cells))
        return "\n".join(lines)
    raise HTTPException(400, "Unsupported file format. Use .csv, .xlsx, .xls, or .txt")


async def extract_text_from_upload(file: UploadFile | None, fallback_text: str) -> str:
    if file is None or not file.filename:
        return fallback_text
    raw = await file.read()
    if len(raw) > MAX_UPLOAD_BYTES:
        raise HTTPException(413, "Uploaded file exceeds 2 MB limit")
    ext = Path(file.filename).suffix.lower()
    if ext in (".txt", ".csv"):
        decoded = raw.decode("utf-8-sig", errors="replace")
        if ext == ".csv":
            reader = csv.reader(io.StringIO(decoded))
            file_text = "\n".join(
                ", ".join(cell.strip() for cell in r if cell.strip())
                for r in reader
                if any(cell.strip() for cell in r)
            )
        else:
            file_text = decoded
    elif ext in (".xlsx", ".xls"):
        file_text = _lines_from_spreadsheet(raw, ext)
    else:
        raise HTTPException(400, "Unsupported file format. Use .csv, .xlsx, .xls, or .txt")
    return f"{fallback_text.strip()}\n{file_text}".strip() if fallback_text.strip() else file_text


def build_preview_payload(text: str) -> dict:
    if len(text) > 500_000:
        raise HTTPException(413, "Upload is too large")
    rows, errors = parse_rows(text)
    if not rows:
        raise HTTPException(400, {"message": "No valid recipient rows found", "errors": errors})
    return {
        "total_count": len(rows),
        "payment_count": sum(1 for r in rows if r["message_kind"] == "payment"),
        "service_count": sum(1 for r in rows if r["message_kind"] == "service"),
        "total_amount": sum(r["amount"] for r in rows if r["amount"] is not None),
        "rows": rows,
        "errors": errors,
    }


async def send_template(
    to: str,
    name: str,
    amount: float | None,
    ref: str,
    upi_id: str,
    sender_name: str = "",
    message_kind: str = "payment",
    template_name: str | None = None,
    language: str | None = None,
) -> str:
    if MOCK_WHATSAPP:
        await asyncio.sleep(0.15)
        return f"wamid.mock.{uuid.uuid4().hex}"
    phone_id = os.getenv("WHATSAPP_PHONE_NUMBER_ID")
    token = os.getenv("WHATSAPP_ACCESS_TOKEN")
    template = template_name or DEFAULT_TEMPLATE_NAME
    lang = language or DEFAULT_TEMPLATE_LANGUAGE
    if not all((phone_id, token, template)):
        raise RuntimeError("WhatsApp Cloud API credentials or template name are missing")

    sender_label = (sender_name or "").strip() or "RupeeQ"
    if message_kind == "service" or amount is None:
        subject_label = "service notice"
        status_label = f"Reference UPI: {upi_id}" if upi_id else "No payment required"
    else:
        subject_label = f"payment reminder of ₹{amount:,.2f}"
        status_label = (
            f"Please pay via UPI: {upi_id}"
            if upi_id
            else "Please contact the sender for payment details"
        )

    payload = {
        "messaging_product": "whatsapp",
        "to": to,
        "type": "template",
        "template": {
            "name": template,
            "language": {"code": lang},
            "components": [
                {
                    "type": "body",
                    "parameters": [
                        {"type": "text", "text": name},
                        {"type": "text", "text": subject_label},
                        {"type": "text", "text": sender_label},
                        {"type": "text", "text": ref},
                        {"type": "text", "text": status_label},
                    ],
                }
            ],
        },
    }

    last_err: Exception | None = None
    async with httpx.AsyncClient(timeout=20) as client:
        for attempt in range(3):
            try:
                res = await client.post(
                    f"{API_URL}/{phone_id}/messages",
                    headers={"Authorization": f"Bearer {token}"},
                    json=payload,
                )
                if res.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                    await asyncio.sleep(1.5 * (attempt + 1))
                    continue
                if res.is_error:
                    raise RuntimeError(f"HTTP {res.status_code}: {res.text[:400]}")
                return res.json()["messages"][0]["id"]
            except Exception as exc:
                last_err = exc
                if attempt < 2 and isinstance(exc, httpx.TransportError):
                    await asyncio.sleep(1.5 * (attempt + 1))
                    continue
                break
    raise RuntimeError(str(last_err) if last_err else "WhatsApp send failed")


async def dispatch_batch(
    batch_id: int,
    refs: list[tuple[str, dict]],
    sender_name: str,
    upi_id: str,
    template_name: str,
    language: str,
) -> None:
    async def _send_one(ref: str, row: dict) -> None:
        async with SEND_SEMAPHORE:
            err_msg = None
            wamid = None
            status = "FAILED"
            try:
                wamid = await send_template(
                    to=row["phone_e164"],
                    name=row["name"],
                    amount=row["amount"],
                    ref=ref,
                    upi_id=upi_id,
                    sender_name=sender_name,
                    message_kind=row["message_kind"],
                    template_name=template_name,
                    language=language,
                )
                status = "SERVICE_SENT" if row["message_kind"] == "service" else "SENT"
            except Exception as exc:
                err_msg = f"{type(exc).__name__}: {exc}"[:500]
            with closing(db()) as conn:
                conn.execute(
                    "UPDATE debtors SET wamid=?, status=?, last_error=?, updated_at=? WHERE payment_ref_id=?",
                    (wamid, status, err_msg, now(), ref),
                )
                conn.commit()

    await asyncio.gather(*(_send_one(ref, row) for ref, row in refs))


def row_dict(row: sqlite3.Row) -> dict:
    return {k: row[k] for k in row.keys()}


def enrich_batch_dict(batch: sqlite3.Row) -> dict:
    d = row_dict(batch)
    try:
        created = datetime.fromisoformat(d["created_at"])
        if created.tzinfo is None:
            created = created.replace(tzinfo=timezone.utc)
    except Exception:
        created = datetime.now(timezone.utc)
    expires = created + timedelta(days=RESPONSE_COLLECTION_DAYS)
    remaining = max(0.0, (expires - datetime.now(timezone.utc)).total_seconds() / 86400.0)
    d["collection_days"] = RESPONSE_COLLECTION_DAYS
    d["collection_expires_at"] = expires.isoformat(timespec="seconds")
    d["days_remaining"] = round(remaining, 1)
    return d


def summarize_debtors(debtors: list[dict]) -> dict[str, int]:
    counts = {
        "queued": 0, "sent": 0, "delivered": 0, "viewed": 0,
        "claimed_paid": 0, "marked_paid": 0, "verified_paid": 0, "failed": 0,
    }
    for row in debtors:
        st = row.get("status", "")
        if st == "PENDING_SEND":
            counts["queued"] += 1
        elif st in ("SENT", "SERVICE_SENT"):
            counts["sent"] += 1
        elif st == "DELIVERED":
            counts["delivered"] += 1
        elif st == "READ":
            counts["viewed"] += 1
        elif st == "CLAIMED_PAID":
            counts["claimed_paid"] += 1
        elif st == "MARKED_PAID":
            counts["marked_paid"] += 1
        elif st == "VERIFIED_PAID":
            counts["verified_paid"] += 1
        elif st == "FAILED":
            counts["failed"] += 1
    return counts


def current_user(request: Request):
    user = request.session.get("user")
    if not user:
        if ENV != "production":
            return {"id": "local-dev-user", "name": "Local Tester"}
        raise HTTPException(401, "Sign in with Meta to continue")
    return user


@app.api_route("/", methods=["GET", "HEAD"], response_class=HTMLResponse)
async def home(request: Request, auth_error: str | None = None):
    maybe_purge_expired_data()
    if request.method == "HEAD":
        return Response(status_code=200)
    user = request.session.get("user")
    if not user:
        return TEMPLATES.TemplateResponse(
            request=request,
            name="marketing.html",
            context={
                "auth_error": auth_error,
                "mock_whatsapp": MOCK_WHATSAPP,
                "env": ENV,
                "collection_days": RESPONSE_COLLECTION_DAYS,
                "retention_days": DATA_RETENTION_DAYS,
            },
        )
    return TEMPLATES.TemplateResponse(
        request=request,
        name="index.html",
        context={
            "user": user,
            "auth_error": auth_error,
            "mock_whatsapp": MOCK_WHATSAPP,
            "env": ENV,
            "collection_days": RESPONSE_COLLECTION_DAYS,
            "retention_days": DATA_RETENTION_DAYS,
        },
    )


@app.get("/welcome", response_class=HTMLResponse)
async def marketing_page(request: Request):
    return TEMPLATES.TemplateResponse(
        request=request,
        name="marketing.html",
        context={
            "mock_whatsapp": MOCK_WHATSAPP,
            "env": ENV,
            "collection_days": RESPONSE_COLLECTION_DAYS,
            "retention_days": DATA_RETENTION_DAYS,
        },
    )


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard_page(request: Request, auth_error: str | None = None):
    maybe_purge_expired_data()
    user = request.session.get("user")
    return TEMPLATES.TemplateResponse(
        request=request,
        name="index.html",
        context={
            "user": user,
            "auth_error": auth_error,
            "mock_whatsapp": MOCK_WHATSAPP,
            "env": ENV,
            "collection_days": RESPONSE_COLLECTION_DAYS,
            "retention_days": DATA_RETENTION_DAYS,
        },
    )


@app.get("/dev-login")
async def dev_login(request: Request):
    if ENV == "production":
        raise HTTPException(404, "Not available in production")
    request.session["user"] = {"id": "local-dev-user", "name": "Local Tester"}
    return RedirectResponse("/dashboard", status_code=302)


@app.post("/auth/logout")
async def logout(request: Request):
    request.session.clear()
    return {"ok": True}


@app.get("/api/whatsapp/templates")
async def list_whatsapp_templates(user=Depends(current_user)):
    if MOCK_WHATSAPP:
        return {
            "templates": [
                {
                    "name": DEFAULT_TEMPLATE_NAME,
                    "language": DEFAULT_TEMPLATE_LANGUAGE,
                    "category": "UTILITY",
                    "body_vars": 5,
                    "body_preview": (
                        "Hello {{1}}, this is an account update regarding your {{2}} with {{3}}. "
                        "Please keep reference number {{4}} for your transaction records. "
                        "Payment or account status: {{5}}."
                    ),
                }
            ]
        }
    waba_id = os.getenv("WHATSAPP_BUSINESS_ACCOUNT_ID")
    token = os.getenv("WHATSAPP_ACCESS_TOKEN")
    if not waba_id or not token:
        return {"templates": []}
    async with httpx.AsyncClient(timeout=15) as client:
        res = await client.get(
            f"{API_URL}/{waba_id}/message_templates",
            params={"status": "APPROVED", "limit": 50},
            headers={"Authorization": f"Bearer {token}"},
        )
        if res.is_error:
            return {"templates": []}
        items = []
        for t in res.json().get("data", []):
            body = next((c for c in t.get("components", []) if c.get("type") == "BODY"), {})
            text = body.get("text", "")
            var_count = len(re.findall(r"\{\{\d+\}\}", text))
            items.append({
                "name": t.get("name"),
                "language": t.get("language"),
                "category": t.get("category", "UTILITY"),
                "body_vars": var_count,
                "body_preview": text[:140],
            })
        return {"templates": items}


@app.post("/api/batches/preview-file")
async def preview_batch_file(
    user=Depends(current_user),
    text: str = Form(""),
    file: UploadFile | None = File(None),
):
    merged = await extract_text_from_upload(file, text)
    return build_preview_payload(merged)


@app.post("/api/batches/upload-file")
async def upload_batch_file(
    background_tasks: BackgroundTasks,
    user=Depends(current_user),
    submitter_phone: str = Form(...),
    sender_name: str = Form(""),
    upi_id: str = Form(""),
    frequency: str = Form("one-time"),
    industry: str = Form("general"),
    template_name: str = Form(""),
    template_language: str = Form("en"),
    text: str = Form(""),
    file: UploadFile | None = File(None),
):
    if frequency not in ALLOWED_FREQUENCIES:
        raise HTTPException(400, "Invalid frequency")
    norm_industry = industry.lower().strip()
    if norm_industry not in ALLOWED_INDUSTRIES:
        raise HTTPException(400, "Invalid industry")
    try:
        submitter = normalize_phone(submitter_phone)
    except ValueError as exc:
        raise HTTPException(400, str(exc))

    clean_upi = upi_id.strip()
    if clean_upi and not UPI_RE.fullmatch(clean_upi):
        raise HTTPException(400, "Invalid UPI ID format (e.g. business@okaxis)")

    merged = await extract_text_from_upload(file, text)
    rows, errors = parse_rows(merged)
    if not rows:
        raise HTTPException(400, {"message": "No valid recipient rows found", "errors": errors})

    tpl = (template_name or "").strip() or DEFAULT_TEMPLATE_NAME
    lang = (template_language or "").strip() or DEFAULT_TEMPLATE_LANGUAGE
    sender = (sender_name or "").strip()[:120] or user.get("name") or "RupeeQ"
    ts = now()
    refs = []

    with closing(db()) as conn:
        cur = conn.execute(
            """
            INSERT INTO batches (
                created_at, submitter_phone, total_count, owner_meta_id,
                sender_name, upi_id, industry, template_name, template_language
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (ts, submitter, len(rows), user["id"], sender, clean_upi, norm_industry, tpl, lang),
        )
        batch_id = int(cur.lastrowid)
        for row in rows:
            ref = f"RQ{batch_id}-{uuid.uuid4().hex[:8].upper()}"
            conn.execute(
                """
                INSERT INTO debtors (
                    batch_id, name, phone_e164, amount, message_kind,
                    frequency, payment_ref_id, status, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING_SEND', ?)
                """,
                (batch_id, row["name"], row["phone_e164"], row["amount"], row["message_kind"], frequency, ref, ts),
            )
            refs.append((ref, row))
        conn.commit()

    background_tasks.add_task(dispatch_batch, batch_id, refs, sender, clean_upi, tpl, lang)
    return {
        "batch_id": batch_id,
        "queued": len(rows),
        "collection_days": RESPONSE_COLLECTION_DAYS,
        "errors": errors,
    }


@app.get("/api/batches")
async def list_batches(user=Depends(current_user)):
    maybe_purge_expired_data()
    with closing(db()) as conn:
        rows = conn.execute(
            "SELECT * FROM batches WHERE owner_meta_id=? ORDER BY id DESC LIMIT 50",
            (user["id"],),
        ).fetchall()
    return {"batches": [enrich_batch_dict(r) for r in rows]}


@app.get("/api/batches/{batch_id}")
async def get_batch(batch_id: int, user=Depends(current_user)):
    with closing(db()) as conn:
        batch = conn.execute(
            "SELECT * FROM batches WHERE id=? AND owner_meta_id=?",
            (batch_id, user["id"]),
        ).fetchone()
        if not batch:
            raise HTTPException(404, "Batch not found")
        debtors = [
            row_dict(r)
            for r in conn.execute("SELECT * FROM debtors WHERE batch_id=? ORDER BY id ASC", (batch_id,)).fetchall()
        ]
    return {
        "batch": enrich_batch_dict(batch),
        "debtors": debtors,
        "summary": summarize_debtors(debtors),
    }


@app.get("/api/batches/{batch_id}/export")
async def export_batch_csv(batch_id: int, user=Depends(current_user)):
    with closing(db()) as conn:
        batch = conn.execute(
            "SELECT * FROM batches WHERE id=? AND owner_meta_id=?",
            (batch_id, user["id"]),
        ).fetchone()
        if not batch:
            raise HTTPException(404, "Batch not found")
        debtors = conn.execute(
            "SELECT name, phone_e164, amount, message_kind, payment_ref_id, status, verified_at, last_error FROM debtors WHERE batch_id=? ORDER BY id ASC",
            (batch_id,),
        ).fetchall()
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["name", "phone_e164", "amount", "message_kind", "payment_ref_id", "status", "verified_at", "last_error"])
    for d in debtors:
        writer.writerow([d[k] for k in d.keys()])
    return Response(
        content=buf.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="rupeeq_batch_{batch_id}.csv"'},
    )


@app.post("/api/debtors/{debtor_id}/mark-paid")
async def mark_debtor_paid(debtor_id: int, user=Depends(current_user)):
    with closing(db()) as conn:
        row = conn.execute(
            "SELECT d.id FROM debtors d JOIN batches b ON b.id = d.batch_id WHERE d.id=? AND b.owner_meta_id=?",
            (debtor_id, user["id"]),
        ).fetchone()
        if not row:
            raise HTTPException(404, "Record not found")
        ts = now()
        conn.execute(
            "UPDATE debtors SET status='MARKED_PAID', verified_at=?, verification_source='manual_owner', updated_at=? WHERE id=?",
            (ts, ts, debtor_id),
        )
        conn.commit()
    return {"ok": True, "status": "MARKED_PAID"}


@app.post("/api/debtors/{debtor_id}/verify")
async def verify_debtor_paid(debtor_id: int, user=Depends(current_user)):
    with closing(db()) as conn:
        row = conn.execute(
            "SELECT d.id FROM debtors d JOIN batches b ON b.id = d.batch_id WHERE d.id=? AND b.owner_meta_id=?",
            (debtor_id, user["id"]),
        ).fetchone()
        if not row:
            raise HTTPException(404, "Record not found")
        ts = now()
        conn.execute(
            "UPDATE debtors SET status='VERIFIED_PAID', verified_at=?, verification_source='owner_verified', updated_at=? WHERE id=?",
            (ts, ts, debtor_id),
        )
        conn.commit()
    return {"ok": True, "status": "VERIFIED_PAID"}


@app.post("/api/account/delete-my-data")
async def delete_my_data(request: Request, user=Depends(current_user)):
    code = f"DEL-{uuid.uuid4().hex[:10].upper()}"
    ts = now()
    with closing(db()) as conn:
        conn.execute("DELETE FROM batches WHERE owner_meta_id=?", (user["id"],))
        conn.execute(
            "INSERT INTO deletion_requests (confirmation_code, owner_meta_id, status, requested_at, completed_at) VALUES (?, ?, 'COMPLETED', ?, ?)",
            (code, user["id"], ts, ts),
        )
        conn.commit()
    request.session.clear()
    return {"ok": True, "confirmation_code": code}


@app.get("/privacy-policy", response_class=HTMLResponse)
async def privacy_policy(request: Request):
    return TEMPLATES.TemplateResponse(
        request=request,
        name="privacy_policy.html",
        context={"retention_days": DATA_RETENTION_DAYS},
    )


@app.get("/terms-of-service", response_class=HTMLResponse)
async def terms_of_service(request: Request):
    return TEMPLATES.TemplateResponse(
        request=request,
        name="terms_of_service.html",
        context={"retention_days": DATA_RETENTION_DAYS},
    )


@app.get("/data-deletion", response_class=HTMLResponse)
async def data_deletion(request: Request):
    return TEMPLATES.TemplateResponse(
        request=request,
        name="data_deletion.html",
        context={"retention_days": DATA_RETENTION_DAYS},
    )


@app.get("/healthz")
@app.get("/health")
async def health():
    return {"ok": True, "env": ENV, "mock_whatsapp": MOCK_WHATSAPP}