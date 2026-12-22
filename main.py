"""RupeeQ: WhatsApp reminder, service notice, and payment reconciliation service."""

import asyncio
import base64
import csv
import hashlib
import hmac
import io
import json
import os
import re
import secrets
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
    Header,
    HTTPException,
    Request,
    UploadFile,
)
from fastapi.responses import HTMLResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
from starlette.middleware.sessions import SessionMiddleware

from meta_auth import router as meta_auth_router

ROOT = Path(__file__).resolve().parent
STATIC_DIR = ROOT / "static"
STATIC_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = os.getenv("DATABASE_PATH", str(ROOT / "rupeeq.db"))
ENV = os.getenv("ENVIRONMENT", "development").lower()
MOCK_WHATSAPP = os.getenv("MOCK_WHATSAPP", "true").lower() == "true"
GRAPH_VERSION = os.getenv("META_GRAPH_VERSION", "v27.0")
API_URL = f"https://graph.facebook.com/{GRAPH_VERSION}"
RESPONSE_COLLECTION_DAYS = max(1, int(os.getenv("RESPONSE_COLLECTION_DAYS", "3")))
DATA_RETENTION_DAYS = int(os.getenv("DATA_RETENTION_DAYS", str(RESPONSE_COLLECTION_DAYS)))
MAX_UPLOAD_BYTES = 2_000_000
TEMPLATES = Jinja2Templates(directory=str(ROOT / "templates"))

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

DELIVERY_RANK = {"PENDING_SEND": 0, "SENT": 1, "SERVICE_SENT": 1, "DELIVERED": 2, "READ": 3}
PHONE_RE = re.compile(r"(?<!\d)(?:\+?91[\s-]*)?([6-9](?:[\s-]*\d){9})(?!\d)")
AMOUNT_RE = re.compile(r"(?<!\d)(?:₹\s*)?(\d{1,3}(?:,\d{3})+|\d+)(?:\.\d{1,2})?(?!\d)")
TEMPLATE_NAME_RE = re.compile(r"^[a-z0-9_]{1,512}$")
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
                upi_id TEXT,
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
            ("upi_id", "ALTER TABLE batches ADD COLUMN upi_id TEXT"),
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


def normalize_template_name(raw: str | None) -> str | None:
    cleaned = (raw or "").strip().lower()
    if not cleaned:
        return None
    if not TEMPLATE_NAME_RE.fullmatch(cleaned):
        raise HTTPException(
            400,
            "Template name must use lowercase letters, numbers, or underscores only",
        )
    return cleaned


def parse_rows(text: str):
    """Accept one recipient per line: Name, Phone, optional Amount (blank => service notice)."""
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
            raise HTTPException(501, "Excel (.xlsx) support requires openpyxl on the server") from exc
        wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
        ws = wb.active
        lines: list[str] = []
        for row in ws.iter_rows(values_only=True):
            cells = [str(c).strip() for c in row if c is not None and str(c).strip() != ""]
            if cells:
                lines.append(", ".join(cells))
        return "\n".join(lines)

    if ext == ".xls":
        try:
            import xlrd
        except ImportError as exc:
            raise HTTPException(501, "Legacy Excel (.xls) support requires xlrd on the server") from exc
        book = xlrd.open_workbook(file_contents=raw)
        sheet = book.sheet_by_index(0)
        lines = []
        for r in range(sheet.nrows):
            cells = [str(sheet.cell_value(r, c)).strip() for c in range(sheet.ncols) if str(sheet.cell_value(r, c)).strip()]
            if cells:
                lines.append(", ".join(cells))
        return "\n".join(lines)

    raise HTTPException(400, "Unsupported file format. Upload .csv, .xlsx, .xls, or .txt")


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
            lines = [", ".join(cell.strip() for cell in r if cell.strip()) for r in reader if any(cell.strip() for cell in r)]
            file_text = "\n".join(lines)
        else:
            file_text = decoded
    elif ext in (".xlsx", ".xls"):
        file_text = _lines_from_spreadsheet(raw, ext)
    else:
        raise HTTPException(400, "Unsupported file format. Use .csv, .xlsx, .xls, or .txt")

    if fallback_text.strip():
        return f"{fallback_text.strip()}\n{file_text}".strip()
    return file_text


def build_preview_payload(text: str) -> dict:
    if len(text) > 500_000:
        raise HTTPException(413, "Upload is too large")
    rows, errors = parse_rows(text)
    if not rows:
        raise HTTPException(400, {"message": "No valid recipient rows found", "errors": errors})
    total_amount = sum(r["amount"] for r in rows if r["amount"] is not None)
    return {
        "total_count": len(rows),
        "payment_count": sum(1 for r in rows if r["message_kind"] == "payment"),
        "service_count": sum(1 for r in rows if r["message_kind"] == "service"),
        "total_amount": total_amount,
        "rows": rows,
        "errors": errors,
    }


async def send_template(
    to: str,
    name: str,
    amount: float | None,
    ref: str,
    upi_id: str,
    template_name: str | None = None,
    language: str | None = None,
    message_kind: str = "payment",
) -> str:
    if MOCK_WHATSAPP:
        return f"wamid.mock.{uuid.uuid4().hex}"
    phone_id = os.getenv("WHATSAPP_PHONE_NUMBER_ID")
    token = os.getenv("WHATSAPP_ACCESS_TOKEN")
    default_template = (
        os.getenv("WHATSAPP_SERVICE_TEMPLATE_NAME", "rupeeq_service_notice")
        if message_kind == "service"
        else os.getenv("WHATSAPP_TEMPLATE_NAME", "rupeeq_payment_reminder")
    )
    template = template_name or default_template
    lang = language or os.getenv("WHATSAPP_TEMPLATE_LANGUAGE", "en")
    if not all((phone_id, token, template)):
        raise RuntimeError("WhatsApp Cloud API credentials or template name are missing")

    amount_label = f"₹{amount:,.2f}" if amount is not None else "Service notice"
    upi_label = upi_id or "N/A"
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
                        {"type": "text", "text": amount_label},
                        {"type": "text", "text": ref},
                        {"type": "text", "text": upi_label},
                    ],
                }
            ],
        },
    }

    last_err: Exception | None = None
    async with httpx.AsyncClient(timeout=20) as client:
        for attempt in range(3):
            try:
                response = await client.post(
                    f"{API_URL}/{phone_id}/messages",
                    headers={"Authorization": f"Bearer {token}"},
                    json=payload,
                )
                if response.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                    await asyncio.sleep(1.5 * (attempt + 1))
                    continue
                if response.is_error:
                    raise RuntimeError(f"HTTP {response.status_code}: {response.text[:400]}")
                data = response.json()
                return data["messages"][0]["id"]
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
    upi_id: str,
    template_name: str | None,
    language: str,
) -> None:
    print(
        f"[dispatch_batch] starting batch={batch_id} count={len(refs)} "
        f"template={template_name} lang={language}",
        flush=True,
    )

    async def _send_one(ref: str, row: dict) -> None:
        async with SEND_SEMAPHORE:
            err_msg: str | None = None
            wamid: str | None = None
            status = "FAILED"
            try:
                wamid = await send_template(
                    to=row["phone_e164"],
                    name=row["name"],
                    amount=row["amount"],
                    ref=ref,
                    upi_id=upi_id,
                    template_name=template_name,
                    language=language,
                    message_kind=row["message_kind"],
                )
                status = "SERVICE_SENT" if row["message_kind"] == "service" else "SENT"
            except Exception as exc:
                err_msg = f"{type(exc).__name__}: {str(exc)}"[:500]
                print(f"[dispatch_batch] FAILED {ref} (batch {batch_id}): {err_msg}", flush=True)
            with closing(db()) as conn:
                conn.execute(
                    "UPDATE debtors SET wamid=?, status=?, last_error=?, updated_at=? WHERE payment_ref_id=?",
                    (wamid, status, err_msg, now(), ref),
                )
                conn.commit()

    await asyncio.gather(*(_send_one(ref, row) for ref, row in refs))
    print(f"[dispatch_batch] finished batch={batch_id}", flush=True)


async def notify_submitter(phone: str, debtor: str, amount: float | None, ref: str, upi_id: str) -> None:
    try:
        template = os.getenv("WHATSAPP_NOTIFY_TEMPLATE_NAME")
        if not template:
            return
        await send_template(phone, debtor, amount, ref, upi_id, template_name=template)
    except Exception as exc:
        print(f"Submitter notification failed for {ref}: {exc}", flush=True)


def row_dict(row: sqlite3.Row) -> dict:
    return {key: row[key] for key in row.keys()}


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
        "queued": 0,
        "sent": 0,
        "delivered": 0,
        "viewed": 0,
        "claimed_paid": 0,
        "marked_paid": 0,
        "verified_paid": 0,
        "failed": 0,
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


def _base64_url_decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


def parse_meta_signed_request(signed_request: str, app_secret: str) -> dict:
    try:
        encoded_sig, encoded_payload = signed_request.split(".", 1)
    except ValueError:
        raise HTTPException(400, "Malformed signed_request")

    expected_sig = hmac.new(
        app_secret.encode("utf-8"),
        encoded_payload.encode("utf-8"),
        hashlib.sha256,
    ).digest()
    actual_sig = _base64_url_decode(encoded_sig)

    if not hmac.compare_digest(expected_sig, actual_sig):
        raise HTTPException(401, "Invalid signed_request signature")

    payload = json.loads(_base64_url_decode(encoded_payload).decode("utf-8"))
    if payload.get("algorithm", "").upper() != "HMAC-SHA256":
        raise HTTPException(400, "Unsupported signed_request algorithm")
    return payload


def delete_user_data(owner_meta_id: str) -> int:
    with closing(db()) as conn:
        cur = conn.execute("DELETE FROM batches WHERE owner_meta_id=?", (owner_meta_id,))
        deleted_batches = cur.rowcount
        conn.commit()
    return deleted_batches


def current_user(request: Request):
    user = request.session.get("user")
    if not user:
        raise HTTPException(401, "Sign in with Meta to continue")
    return user


class PreviewRequest(BaseModel):
    text: str


class Upload(BaseModel):
    text: str
    submitter_phone: str
    upi_id: str = ""
    frequency: str = "one-time"
    industry: str = "general"
    template_name: str | None = None
    template_language: str = "en"


def _render_template_file(filename: str) -> HTMLResponse:
    path = ROOT / "templates" / filename
    if not path.exists():
        raise HTTPException(404, f"{filename} not found")
    return HTMLResponse(path.read_text(encoding="utf-8"))


def _queue_batch_from_text(
    *,
    text: str,
    submitter_phone: str,
    upi_id: str,
    frequency: str,
    industry: str,
    template_name: str | None,
    template_language: str,
    owner_meta_id: str,
    background_tasks: BackgroundTasks,
) -> dict:
    if frequency not in ALLOWED_FREQUENCIES:
        raise HTTPException(400, "Invalid reminder frequency")
    norm_industry = industry.lower().strip()
    if norm_industry not in ALLOWED_INDUSTRIES:
        raise HTTPException(400, "Invalid industry")
    if len(text) > 500_000:
        raise HTTPException(413, "Upload is too large")
    try:
        submitter = normalize_phone(submitter_phone)
    except ValueError as exc:
        raise HTTPException(400, str(exc))

    clean_upi = upi_id.strip()
    if clean_upi and not re.fullmatch(r"[A-Za-z0-9._-]{2,128}@[A-Za-z0-9.-]{2,64}", clean_upi):
        raise HTTPException(400, "Enter a valid UPI ID, for example business@bank")

    rows, errors = parse_rows(text)
    if not rows:
        raise HTTPException(400, {"message": "No valid recipient rows found", "errors": errors})

    clean_template = normalize_template_name(template_name)
    lang = (template_language or "en").strip() or "en"

    with closing(db()) as conn:
        cur = conn.execute(
            """
            INSERT INTO batches(created_at,submitter_phone,total_count,owner_meta_id,upi_id,industry,template_name,template_language)
            VALUES(?,?,?,?,?,?,?,?)
            """,
            (now(), submitter, len(rows), owner_meta_id, clean_upi, norm_industry, clean_template, lang),
        )
        batch_id = cur.lastrowid
        refs: list[tuple[str, dict]] = []
        ts = now()
        for row in rows:
            ref = "RQ-" + secrets.token_urlsafe(9).replace("-", "").replace("_", "")[:12].upper()
            refs.append((ref, row))
            conn.execute(
                """
                INSERT INTO debtors(batch_id,name,phone_e164,amount,message_kind,frequency,payment_ref_id,status,updated_at)
                VALUES(?,?,?,?,?,?,?,'PENDING_SEND',?)
                """,
                (batch_id, row["name"], row["phone_e164"], row["amount"], row["message_kind"], frequency, ref, ts),
            )
        conn.commit()

    background_tasks.add_task(dispatch_batch, batch_id, refs, clean_upi, clean_template, lang)
    return {
        "batch_id": batch_id,
        "total_count": len(rows),
        "queued": len(rows),
        "errors": errors,
        "collection_days": RESPONSE_COLLECTION_DAYS,
        "mock_whatsapp": MOCK_WHATSAPP,
    }


@app.get("/", response_class=HTMLResponse)
async def home(request: Request):
    return TEMPLATES.TemplateResponse(
        request=request,
        name="index.html",
        context={
            "mock_whatsapp": MOCK_WHATSAPP,
            "user": request.session.get("user"),
            "auth_error": request.query_params.get("auth"),
            "retention_days": DATA_RETENTION_DAYS,
            "collection_days": RESPONSE_COLLECTION_DAYS,
        },
    )


@app.get("/privacy-policy", response_class=HTMLResponse)
async def privacy_policy_page():
    return _render_template_file("privacy-policy.html")


@app.get("/terms-of-service", response_class=HTMLResponse)
async def terms_of_service_page():
    return _render_template_file("terms-of-service.html")


@app.get("/data-deletion", response_class=HTMLResponse)
async def data_deletion_status(code: str = ""):
    status_block = ""
    if code:
        with closing(db()) as conn:
            row = conn.execute(
                "SELECT confirmation_code, status, requested_at, completed_at FROM deletion_requests WHERE confirmation_code=?",
                (code.strip(),),
            ).fetchone()
        if row:
            status_block = (
                f"<div style='padding:16px;background:#ecfdf5;border:1px solid #a7f3d0;border-radius:8px;margin-bottom:20px;'>"
                f"<strong>Confirmation Code:</strong> {row['confirmation_code']}<br>"
                f"<strong>Status:</strong> {row['status']}<br>"
                f"<strong>Requested:</strong> {row['requested_at']}<br>"
                f"<strong>Completed:</strong> {row['completed_at'] or 'In progress'}</div>"
            )
        else:
            status_block = (
                "<div style='padding:16px;background:#fef2f2;border:1px solid #fecaca;border-radius:8px;margin-bottom:20px;'>"
                "No deletion request found for that confirmation code.</div>"
            )

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Data Deletion — RupeeQ</title>
  <link rel="icon" type="image/png" href="/static/App_Icon.png" />
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; line-height: 1.6; color: #1f2937; max-width: 760px; margin: 40px auto; padding: 0 20px; background: #f9fafb; }}
    .card {{ background: #fff; padding: 32px; border-radius: 10px; box-shadow: 0 1px 4px rgba(0,0,0,0.08); }}
    h1 {{ margin-top: 0; color: #111827; }}
    a {{ color: #2563eb; }}
  </style>
</head>
<body>
  <div class="card">
    <h1>Data Deletion — RupeeQ</h1>
    {status_block}
    <p>You can delete your RupeeQ data (uploaded batches, recipient lists, and payment status logs) in any of these ways:</p>
    <ul>
      <li><strong>Via Facebook Settings:</strong> Go to your Facebook profile → <em>Settings &amp; Privacy → Settings → Apps and Websites</em>, remove <strong>RupeeQ</strong>, and click <strong>Send Request</strong> under Removed Apps to trigger automatic deletion.</li>
      <li><strong>In-App Self-Service:</strong> Sign in to RupeeQ and use the <strong>Delete My Data</strong> option in your account controls.</li>
      <li><strong>Via Email:</strong> Send a request to <a href="mailto:kamalsoni3839@gmail.com">kamalsoni3839@gmail.com</a> with the subject <strong>"Data Deletion Request — RupeeQ"</strong>.</li>
    </ul>
    <p>Standard collection &amp; retention: batch files and responses are kept in your account for <strong>{RESPONSE_COLLECTION_DAYS} days</strong> (retention policy: <strong>{DATA_RETENTION_DAYS} days</strong>, or until deleted earlier by request).</p>
    <p><a href="/">← Back to RupeeQ</a> · <a href="/privacy-policy">Privacy Policy</a> · <a href="/terms-of-service">Terms of Service</a></p>
  </div>
</body>
</html>"""
    return HTMLResponse(html)


@app.post("/api/meta/data-deletion")
async def meta_data_deletion_callback(request: Request):
    app_secret = os.getenv("META_APP_SECRET")
    if not app_secret:
        raise HTTPException(503, "META_APP_SECRET is not configured")

    form = await request.form()
    signed_request = str(form.get("signed_request", ""))
    if not signed_request:
        raise HTTPException(400, "Missing signed_request")

    data = parse_meta_signed_request(signed_request, app_secret)
    user_id = str(data.get("user_id", "")).strip()
    if not user_id:
        raise HTTPException(400, "Missing user_id in signed_request")

    confirmation_code = f"DEL-{secrets.token_hex(6).upper()}"
    ts = now()
    delete_user_data(user_id)

    with closing(db()) as conn:
        conn.execute(
            """
            INSERT INTO deletion_requests(confirmation_code, owner_meta_id, status, requested_at, completed_at)
            VALUES(?, ?, 'COMPLETED', ?, ?)
            """,
            (confirmation_code, user_id, ts, ts),
        )
        conn.commit()

    base_url = str(request.base_url).rstrip("/")
    return {
        "url": f"{base_url}/data-deletion?code={confirmation_code}",
        "confirmation_code": confirmation_code,
    }


@app.post("/api/account/delete-my-data")
async def self_service_delete(request: Request, user=Depends(current_user)):
    deleted_batches = delete_user_data(user["id"])
    request.session.clear()
    return {"ok": True, "deleted_batches": deleted_batches}


@app.get("/healthz")
async def health():
    with closing(db()) as conn:
        conn.execute("SELECT 1").fetchone()
    return {
        "ok": True,
        "mock_whatsapp": MOCK_WHATSAPP,
        "env": ENV,
        "collection_days": RESPONSE_COLLECTION_DAYS,
        "retention_days": DATA_RETENTION_DAYS,
    }


@app.post("/auth/logout")
async def logout(request: Request):
    request.session.clear()
    return {"ok": True}


@app.get("/api/whatsapp/templates")
async def list_meta_templates(user=Depends(current_user)):
    """Fetch approved WhatsApp message templates from Meta Cloud API."""
    if MOCK_WHATSAPP:
        return {
            "templates": [
                {
                    "name": "rupeeq_payment_reminder",
                    "language": "en",
                    "category": "UTILITY",
                    "status": "APPROVED",
                    "body_vars": 4,
                    "body_preview": "Hi {{1}}, payment reminder of {{2}} (Ref: {{3}}). Pay via UPI: {{4}}.",
                },
                {
                    "name": "rupeeq_service_notice",
                    "language": "en",
                    "category": "UTILITY",
                    "status": "APPROVED",
                    "body_vars": 4,
                    "body_preview": "Hi {{1}}, {{2}} update (Ref: {{3}}). Contact UPI: {{4}}.",
                },
            ],
            "mock": True,
        }

    waba_id = os.getenv("WHATSAPP_BUSINESS_ACCOUNT_ID", "1619942403235869")
    token = os.getenv("WHATSAPP_ACCESS_TOKEN")
    if not waba_id or not token:
        raise HTTPException(503, "WHATSAPP_BUSINESS_ACCOUNT_ID or WHATSAPP_ACCESS_TOKEN is missing")

    url = f"{API_URL}/{waba_id}/message_templates"
    params = {"fields": "name,language,status,category,components", "limit": 100}
    async with httpx.AsyncClient(timeout=15) as client:
        resp = await client.get(url, headers={"Authorization": f"Bearer {token}"}, params=params)
    if resp.is_error:
        raise HTTPException(resp.status_code, f"Meta API error: {resp.text[:300]}")

    approved = []
    for t in resp.json().get("data", []):
        if t.get("status") != "APPROVED":
            continue
        body_text = ""
        for comp in t.get("components", []):
            if comp.get("type") == "BODY":
                body_text = comp.get("text", "")
                break
        body_vars = len(set(re.findall(r"\{\{\s*(\d+)\s*\}\}", body_text)))
        approved.append({
            "name": t.get("name"),
            "language": t.get("language"),
            "category": t.get("category"),
            "status": t.get("status"),
            "body_vars": body_vars,
            "body_preview": body_text,
        })

    return {"templates": approved, "mock": False}


@app.post("/api/batches/preview")
async def preview_batch(data: PreviewRequest, user=Depends(current_user)):
    return build_preview_payload(data.text)


@app.post("/api/batches/preview-file")
async def preview_batch_file(
    text: str = Form(""),
    file: UploadFile | None = File(default=None),
    user=Depends(current_user),
):
    combined = await extract_text_from_upload(file, text)
    return build_preview_payload(combined)


@app.post("/api/batches/upload")
async def upload(data: Upload, background_tasks: BackgroundTasks, user=Depends(current_user)):
    return _queue_batch_from_text(
        text=data.text,
        submitter_phone=data.submitter_phone,
        upi_id=data.upi_id,
        frequency=data.frequency,
        industry=data.industry,
        template_name=data.template_name,
        template_language=data.template_language,
        owner_meta_id=user["id"],
        background_tasks=background_tasks,
    )


@app.post("/api/batches/upload-file")
async def upload_file(
    background_tasks: BackgroundTasks,
    submitter_phone: str = Form(...),
    upi_id: str = Form(""),
    frequency: str = Form("one-time"),
    industry: str = Form("general"),
    template_name: str | None = Form(default=None),
    template_language: str = Form("en"),
    text: str = Form(""),
    file: UploadFile | None = File(default=None),
    user=Depends(current_user),
):
    combined = await extract_text_from_upload(file, text)
    return _queue_batch_from_text(
        text=combined,
        submitter_phone=submitter_phone,
        upi_id=upi_id,
        frequency=frequency,
        industry=industry,
        template_name=template_name,
        template_language=template_language,
        owner_meta_id=user["id"],
        background_tasks=background_tasks,
    )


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
    maybe_purge_expired_data()
    with closing(db()) as conn:
        batch = conn.execute("SELECT * FROM batches WHERE id=? AND owner_meta_id=?", (batch_id, user["id"])).fetchone()
        if not batch:
            raise HTTPException(404, "Batch not found")
        rows = conn.execute("SELECT * FROM debtors WHERE batch_id=? ORDER BY id DESC", (batch_id,)).fetchall()
    debtors = [row_dict(row) for row in rows]
    return {"batch": enrich_batch_dict(batch), "debtors": debtors, "summary": summarize_debtors(debtors)}


@app.get("/api/latest-batch")
async def latest_batch(user=Depends(current_user)):
    maybe_purge_expired_data()
    with closing(db()) as conn:
        batch = conn.execute("SELECT * FROM batches WHERE owner_meta_id=? ORDER BY id DESC LIMIT 1", (user["id"],)).fetchone()
        if not batch:
            return {"batch": None, "debtors": [], "summary": summarize_debtors([])}
        rows = conn.execute("SELECT * FROM debtors WHERE batch_id=? ORDER BY id DESC", (batch["id"],)).fetchall()
    debtors = [row_dict(row) for row in rows]
    return {"batch": enrich_batch_dict(batch), "debtors": debtors, "summary": summarize_debtors(debtors)}


@app.post("/api/debtors/{debtor_id}/mark-paid")
async def mark_paid_by_user(debtor_id: int, user=Depends(current_user)):
    with closing(db()) as conn:
        row = conn.execute(
            "SELECT d.id, d.status FROM debtors d JOIN batches b ON b.id=d.batch_id WHERE d.id=? AND b.owner_meta_id=?",
            (debtor_id, user["id"]),
        ).fetchone()
        if not row:
            raise HTTPException(404, "Payment request not found")
        if row["status"] == "VERIFIED_PAID":
            return {"ok": True, "status": "VERIFIED_PAID", "locked": True}
        ts = now()
        conn.execute(
            """
            UPDATE debtors
            SET status='MARKED_PAID', verified_at=?, verification_source='user_marked', last_error=NULL, updated_at=?
            WHERE id=?
            """,
            (ts, ts, debtor_id),
        )
        conn.commit()
    return {"ok": True, "status": "MARKED_PAID", "verification_source": "user_marked"}


@app.post("/api/debtors/{debtor_id}/verify")
async def manually_verify_payment(debtor_id: int, user=Depends(current_user)):
    with closing(db()) as conn:
        row = conn.execute(
            "SELECT d.id, d.status FROM debtors d JOIN batches b ON b.id=d.batch_id WHERE d.id=? AND b.owner_meta_id=?",
            (debtor_id, user["id"]),
        ).fetchone()
        if not row:
            raise HTTPException(404, "Payment request not found")
        if row["status"] == "VERIFIED_PAID":
            return {"ok": True, "status": "VERIFIED_PAID", "duplicate": True}
        ts = now()
        conn.execute(
            "UPDATE debtors SET status='VERIFIED_PAID', verified_at=?, verification_source='manual', last_error=NULL, updated_at=? WHERE id=?",
            (ts, ts, debtor_id),
        )
        conn.commit()
    return {"ok": True, "status": "VERIFIED_PAID", "verification_source": "manual"}


@app.get("/api/batches/{batch_id}/export")
async def export_batch(batch_id: int, user=Depends(current_user)):
    with closing(db()) as conn:
        batch = conn.execute("SELECT id FROM batches WHERE id=? AND owner_meta_id=?", (batch_id, user["id"])).fetchone()
        if not batch:
            raise HTTPException(404, "Batch not found")
        rows = conn.execute(
            """
            SELECT name, phone_e164, amount, message_kind, frequency, payment_ref_id,
                   status, wamid, last_error, updated_at, verified_at, verification_source
            FROM debtors WHERE batch_id=? ORDER BY id
            """,
            (batch_id,),
        ).fetchall()
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(
        [
            "Name",
            "Phone",
            "Amount INR",
            "Kind",
            "Frequency",
            "Payment ref",
            "Status",
            "WhatsApp message ID",
            "Last error",
            "Updated at",
            "Verified at",
            "Verification source",
        ]
    )
    for row in rows:
        writer.writerow(
            [
                row["name"],
                row["phone_e164"],
                "" if row["amount"] is None else row["amount"],
                row["message_kind"],
                row["frequency"],
                row["payment_ref_id"],
                row["status"],
                row["wamid"] or "",
                row["last_error"] or "",
                row["updated_at"],
                row["verified_at"] or "",
                row["verification_source"] or "",
            ]
        )
    return Response(
        output.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="rupeeq-batch-{batch_id}.csv"'},
    )


@app.get("/webhook/whatsapp")
async def verify_whatsapp_webhook(request: Request):
    query = request.query_params
    verify_token = os.getenv("WEBHOOK_VERIFY_TOKEN")
    if ENV == "production" and not verify_token:
        raise HTTPException(503, "WEBHOOK_VERIFY_TOKEN must be set in production")
    if query.get("hub.mode") == "subscribe" and hmac.compare_digest(
        query.get("hub.verify_token", ""), verify_token or "rupeeq-dev"
    ):
        return Response(query.get("hub.challenge", ""), media_type="text/plain")
    raise HTTPException(403, "Webhook verification failed")


def verify_meta_signature(raw: bytes, signature: str | None) -> None:
    secret = os.getenv("META_APP_SECRET")
    if not secret:
        if MOCK_WHATSAPP and ENV != "production":
            return
        raise HTTPException(503, "META_APP_SECRET must be configured for webhook verification")
    expected = "sha256=" + hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    if not signature or not hmac.compare_digest(expected, signature):
        raise HTTPException(401, "Invalid Meta webhook signature")


def log_event(conn: sqlite3.Connection, event_id: str, payload) -> bool:
    cur = conn.execute(
        "INSERT OR IGNORE INTO webhook_logs(event_id, payload_json, processed_at) VALUES(?,?,?)",
        (event_id, json.dumps(payload, separators=(",", ":")), now()),
    )
    return cur.rowcount == 1


@app.post("/webhook/whatsapp")
async def receive_whatsapp_webhook(request: Request, x_hub_signature_256: str | None = Header(default=None)):
    raw = await request.body()
    verify_meta_signature(raw, x_hub_signature_256)
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError:
        raise HTTPException(400, "Invalid JSON")

    with closing(db()) as conn:
        for entry in payload.get("entry", []):
            for change in entry.get("changes", []):
                value = change.get("value", {})
                for status in value.get("statuses", []):
                    wamid, provider_status = status.get("id"), status.get("status", "").lower()
                    if not wamid:
                        continue
                    event_id = "status:" + hashlib.sha256(json.dumps(status, sort_keys=True).encode()).hexdigest()
                    if not log_event(conn, event_id, status):
                        continue
                    row = conn.execute("SELECT status FROM debtors WHERE wamid=?", (wamid,)).fetchone()
                    if not row or row["status"] in ("CLAIMED_PAID", "MARKED_PAID", "VERIFIED_PAID"):
                        continue
                    target = {"sent": "SENT", "delivered": "DELIVERED", "read": "READ", "failed": "FAILED"}.get(provider_status)
                    err_detail = None
                    if target == "FAILED":
                        errs = status.get("errors") or []
                        if errs:
                            err_detail = json.dumps(errs[0])[:500]
                    if target and (target == "FAILED" or DELIVERY_RANK.get(target, 0) >= DELIVERY_RANK.get(row["status"], 0)):
                        conn.execute(
                            "UPDATE debtors SET status=?, last_error=COALESCE(?, last_error), updated_at=? WHERE wamid=?",
                            (target, err_detail, now(), wamid),
                        )

                for message in value.get("messages", []):
                    event_id = "message:" + str(message.get("id", ""))
                    if event_id == "message:":
                        event_id = "message:" + hashlib.sha256(json.dumps(message, sort_keys=True).encode()).hexdigest()
                    if not log_event(conn, event_id, message):
                        continue
                    text = (
                        message.get("button", {}).get("text", "")
                        or message.get("interactive", {}).get("button_reply", {}).get("title", "")
                        or message.get("text", {}).get("body", "")
                    )
                    if "paid" not in text.lower():
                        continue
                    source = re.sub(r"\D", "", message.get("from", ""))
                    context_wamid = message.get("context", {}).get("id")
                    debtor = None
                    if context_wamid:
                        debtor = conn.execute("SELECT id FROM debtors WHERE wamid=? AND phone_e164=?", (context_wamid, source)).fetchone()
                    if not debtor:
                        debtor = conn.execute(
                            "SELECT id FROM debtors WHERE phone_e164=? AND status IN ('SENT','SERVICE_SENT','DELIVERED','READ','FAILED') ORDER BY id DESC LIMIT 1",
                            (source,),
                        ).fetchone()
                    if debtor:
                        conn.execute(
                            "UPDATE debtors SET status='CLAIMED_PAID', updated_at=? WHERE id=? AND status NOT IN ('MARKED_PAID','VERIFIED_PAID')",
                            (now(), debtor["id"]),
                        )
        conn.commit()
    return {"ok": True}


@app.post("/webhook/payment")
async def payment_webhook(request: Request, x_rupeeq_signature: str | None = Header(default=None)):
    raw = await request.body()
    secret = os.getenv("PAYMENT_WEBHOOK_SECRET")
    if not secret:
        raise HTTPException(503, "Set PAYMENT_WEBHOOK_SECRET before accepting payment events")
    expected = "sha256=" + hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    if not x_rupeeq_signature or not hmac.compare_digest(expected, x_rupeeq_signature):
        raise HTTPException(401, "Invalid payment webhook signature")
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        raise HTTPException(400, "Invalid JSON")

    ref = str(data.get("payment_ref_id", ""))
    if not ref or str(data.get("status", "")).lower() not in ("success", "paid", "captured"):
        raise HTTPException(400, "A successful payment_ref_id is required")

    event_id = "payment:" + str(data.get("event_id") or f"{ref}:{data.get('status')}")
    notify = None
    with closing(db()) as conn:
        if not log_event(conn, event_id, data):
            return {"ok": True, "duplicate": True}
        row = conn.execute(
            "SELECT d.id, d.name, d.amount, d.status, b.submitter_phone, b.upi_id FROM debtors d JOIN batches b ON b.id=d.batch_id WHERE d.payment_ref_id=?",
            (ref,),
        ).fetchone()
        if not row:
            conn.rollback()
            raise HTTPException(404, "Payment reference not found")
        if row["status"] != "VERIFIED_PAID":
            ts = now()
            conn.execute(
                "UPDATE debtors SET status='VERIFIED_PAID', verified_at=?, verification_source='gateway', last_error=NULL, updated_at=? WHERE id=?",
                (ts, ts, row["id"]),
            )
            notify = (row["submitter_phone"], row["name"], row["amount"], ref, row["upi_id"] or "")
        conn.commit()
    if notify:
        await notify_submitter(*notify)
    return {"ok": True, "status": "VERIFIED_PAID"}