import os
import secrets
from urllib.parse import urlencode

import httpx
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import RedirectResponse

router = APIRouter(prefix="/auth/meta", tags=["meta-auth"])

META_GRAPH_VERSION = os.getenv("META_GRAPH_VERSION", "v27.0")
META_CONFIG_ID = os.getenv("META_CONFIG_ID", "").strip()
DEFAULT_SCOPES = "public_profile,whatsapp_business_management,whatsapp_business_messaging"
STATE_SESSION_KEY = "meta_oauth_state"


def _meta_credentials() -> tuple[str, str, str]:
    app_id = os.getenv("META_APP_ID", "").strip()
    app_secret = os.getenv("META_APP_SECRET", "").strip()
    redirect_uri = os.getenv("META_REDIRECT_URI", "").strip()
    if not app_id or not app_secret or not redirect_uri:
        raise RuntimeError("META_APP_ID, META_APP_SECRET, and META_REDIRECT_URI must be set")
    return app_id, app_secret, redirect_uri


@router.get("/start")
async def meta_login_start(request: Request):
    try:
        app_id, _, redirect_uri = _meta_credentials()
    except RuntimeError:
        return RedirectResponse(url="/?auth=unconfigured", status_code=303)

    state = secrets.token_urlsafe(24)
    request.session[STATE_SESSION_KEY] = state

    params = {
        "client_id": app_id,
        "redirect_uri": redirect_uri,
        "response_type": "code",
        "state": state,
    }
    if META_CONFIG_ID:
        params["config_id"] = META_CONFIG_ID
        params["override_default_response_type"] = "true"
    else:
        params["scope"] = os.getenv("META_OAUTH_SCOPES", DEFAULT_SCOPES)

    auth_url = f"https://www.facebook.com/{META_GRAPH_VERSION}/dialog/oauth?{urlencode(params)}"
    return RedirectResponse(url=auth_url, status_code=303)


@router.get("/callback")
async def meta_login_callback(
    request: Request,
    code: str | None = Query(default=None),
    state: str | None = Query(default=None),
    error: str | None = Query(default=None),
    error_description: str | None = Query(default=None),
):
    expected_state = request.session.pop(STATE_SESSION_KEY, None)

    if error:
        return RedirectResponse(url="/?auth=cancelled", status_code=303)

    if not code or not state or not expected_state or not secrets.compare_digest(state, expected_state):
        raise HTTPException(status_code=400, detail="Invalid or expired OAuth state")

    try:
        app_id, app_secret, redirect_uri = _meta_credentials()
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))

    base_url = f"https://graph.facebook.com/{META_GRAPH_VERSION}"
    async with httpx.AsyncClient(timeout=20.0) as client:
        token_resp = await client.get(
            f"{base_url}/oauth/access_token",
            params={
                "client_id": app_id,
                "client_secret": app_secret,
                "redirect_uri": redirect_uri,
                "code": code,
            },
        )
        token_data = token_resp.json() if token_resp.content else {}
        if token_resp.status_code != 200 or not token_data.get("access_token"):
            raise HTTPException(status_code=502, detail={"token_exchange_failed": token_data})

        access_token = token_data["access_token"]
        me_resp = await client.get(
            f"{base_url}/me",
            params={"fields": "id,name", "access_token": access_token},
        )
        me_data = me_resp.json() if me_resp.content else {}
        if me_resp.status_code != 200 or not me_data.get("id"):
            raise HTTPException(status_code=502, detail={"profile_fetch_failed": me_data})

    request.session.clear()
    request.session["user"] = {
        "id": str(me_data["id"]),
        "name": me_data.get("name") or "Business owner",
        "email": None,
    }
    request.session["meta_token_expires_in"] = token_data.get("expires_in")
    # For live WhatsApp sending, prefer a System User WHATSAPP_ACCESS_TOKEN in env vars
    # rather than relying on short-lived user session cookies.
    return RedirectResponse(url="/", status_code=303)