import os
import secrets
from urllib.parse import urlencode

import httpx
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import RedirectResponse

router = APIRouter(prefix="/auth/meta", tags=["meta-auth"])

META_GRAPH_VERSION = os.getenv("META_GRAPH_VERSION", "v27.0")
META_APP_ID = os.environ["META_APP_ID"]
META_APP_SECRET = os.environ["META_APP_SECRET"]
META_REDIRECT_URI = os.environ["META_REDIRECT_URI"]  # Must match Meta Dashboard exact URL
META_CONFIG_ID = os.getenv("META_CONFIG_ID", "").strip()  # Required for Facebook Login for Business configs

# Supported WhatsApp / Business scopes (avoid requesting unapproved 'email' in login)
DEFAULT_SCOPES = "public_profile,whatsapp_business_management,whatsapp_business_messaging"

# Fallback in-memory state store for quick dev testing; prefer request.session or Redis/DB
OAUTH_STATES: dict[str, bool] = {}


@router.get("/start")
async def meta_login_start(request: Request):
    state = secrets.token_urlsafe(24)
    OAUTH_STATES[state] = True
    request.session["meta_oauth_state"] = state

    params = {
        "client_id": META_APP_ID,
        "redirect_uri": META_REDIRECT_URI,
        "response_type": "code",
        "state": state,
    }

    # Facebook Login for Business uses a Configuration ID (config_id) instead of legacy scope=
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
    if error:
        request.session.pop("meta_oauth_state", None)
        return RedirectResponse(url="/?auth=cancelled", status_code=303)

    session_state = request.session.pop("meta_oauth_state", None)
    memory_state_valid = bool(state and OAUTH_STATES.pop(state, None) is not None)
    session_state_valid = bool(state and session_state and secrets.compare_digest(state, session_state))

    if not code or not (session_state_valid or memory_state_valid):
        raise HTTPException(status_code=400, detail="Invalid or expired OAuth state")

    token_url = f"https://graph.facebook.com/{META_GRAPH_VERSION}/oauth/access_token"
    token_params = {
        "client_id": META_APP_ID,
        "client_secret": META_APP_SECRET,
        "redirect_uri": META_REDIRECT_URI,
        "code": code,
    }

    async with httpx.AsyncClient(timeout=20.0) as client:
        token_resp = await client.get(token_url, params=token_params)
        token_data = token_resp.json()

        if token_resp.status_code != 200 or "access_token" not in token_data:
            raise HTTPException(status_code=502, detail={"token_exchange_failed": token_data})

        access_token = token_data["access_token"]

        # Request only id and name; email is intentionally omitted until App Review approves it
        me_resp = await client.get(
            f"https://graph.facebook.com/{META_GRAPH_VERSION}/me",
            params={"fields": "id,name", "access_token": access_token},
        )
        me_data = me_resp.json()

        if me_resp.status_code != 200 or not me_data.get("id"):
            raise HTTPException(status_code=502, detail={"profile_fetch_failed": me_data})

    user_profile = {
        "id": str(me_data["id"]),
        "name": me_data.get("name") or "Business owner",
        "email": None,
    }

    request.session.clear()
    request.session["user"] = {
        "id": user_profile["id"],
        "name": user_profile["name"],
    }
    request.session["meta_expires_in"] = token_data.get("expires_in")
    # Persist access_token in an encrypted DB/secret store in production rather than cookies
    request.session["meta_access_token"] = access_token

    return RedirectResponse(url="/", status_code=303)