import os
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

import httpx
from fastapi import APIRouter, Cookie, HTTPException
from fastapi.responses import JSONResponse, RedirectResponse

from .db import get_conn

AIRFLOW_URL = "http://airflow:8080"
AIRFLOW_USER = "admin"

router = APIRouter(prefix="/api/auth")

FORTY_TWO_AUTH_URL = "https://api.intra.42.fr/oauth/authorize"
FORTY_TWO_TOKEN_URL = "https://api.intra.42.fr/oauth/token"
FORTY_TWO_ME_URL = "https://api.intra.42.fr/v2/me"

CLIENT_ID = os.getenv("FORTY_TWO_CLIENT_ID")
CLIENT_SECRET = os.getenv("FORTY_TWO_CLIENT_SECRET")
REDIRECT_URI = os.getenv("FORTY_TWO_REDIRECT_URI")
SESSION_EXPIRE_HOURS = int(os.getenv("SESSION_EXPIRE_HOURS", "24"))


@router.get("/login")
def login():
    params = urlencode({
        "client_id": CLIENT_ID,
        "redirect_uri": REDIRECT_URI,
        "response_type": "code",
    })
    return RedirectResponse(f"{FORTY_TWO_AUTH_URL}?{params}")


@router.get("/callback")
async def callback(code: str):
    # Exchange code for access token
    async with httpx.AsyncClient() as client:
        token_resp = await client.post(
            FORTY_TWO_TOKEN_URL,
            data={
                "grant_type": "authorization_code",
                "client_id": CLIENT_ID,
                "client_secret": CLIENT_SECRET,
                "code": code,
                "redirect_uri": REDIRECT_URI,
            },
        )

    if token_resp.status_code != 200:
        raise HTTPException(status_code=400, detail="Failed to exchange OAuth code")

    token_data = token_resp.json()
    api_token = token_data["access_token"]

    # Fetch user profile
    async with httpx.AsyncClient() as client:
        me_resp = await client.get(
            FORTY_TWO_ME_URL,
            headers={"Authorization": f"Bearer {api_token}"},
        )

    if me_resp.status_code != 200:
        raise HTTPException(status_code=400, detail="Failed to fetch user profile")

    me = me_resp.json()
    user_id = me["id"]
    login = me["login"]

    # Upsert user
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO users (id, login, displayname)
                VALUES (%s, %s, %s)
                ON CONFLICT (id) DO UPDATE
                SET login = EXCLUDED.login,
                    displayname = EXCLUDED.displayname
                """,
                (user_id, login, me.get("displayname", login)),
            )

            # Create session
            session_token = secrets.token_urlsafe(32)
            expires_at = datetime.now(timezone.utc) + timedelta(hours=SESSION_EXPIRE_HOURS)
            cur.execute(
                """
                INSERT INTO sessions (token, login, user_id, api_token, expires_at)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (session_token, login, user_id, api_token, expires_at),
            )
        conn.commit()

    # Check if graph exists and is fresh (< 7 days)
    needs_ingest = True
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, generated_at FROM graph_cache WHERE login = %s",
                (login,),
            )
            cache = cur.fetchone()
    if cache and cache["status"] == "ready":
        age = (datetime.now(timezone.utc) - cache["generated_at"].replace(tzinfo=timezone.utc)).days
        if age < 7:
            needs_ingest = False

    if needs_ingest:
        # Mark pending and trigger DAG
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO graph_cache (login, graph_json, status)
                    VALUES (%s, NULL, 'pending')
                    ON CONFLICT (login) DO UPDATE SET status = 'pending'
                    """,
                    (login,),
                )
            conn.commit()
        async with httpx.AsyncClient() as client:
            await client.post(
                f"{AIRFLOW_URL}/api/v1/dags/ingest_user/dagRuns",
                json={"conf": {"login": login, "user_id": user_id}},
                auth=(AIRFLOW_USER, os.getenv("AIRFLOW_ADMIN_PASSWORD", "admin")),
            )

    response = RedirectResponse(url="/loading.html")
    response.set_cookie(
        key="session",
        value=session_token,
        httponly=True,
        samesite="lax",
        max_age=SESSION_EXPIRE_HOURS * 3600,
    )
    return response


@router.get("/me")
def me(session: str = Cookie(default=None)):
    if not session:
        raise HTTPException(status_code=401, detail="Not authenticated")

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT login, user_id, expires_at FROM sessions WHERE token = %s",
                (session,),
            )
            row = cur.fetchone()

    if not row:
        raise HTTPException(status_code=401, detail="Invalid session")

    if row["expires_at"].replace(tzinfo=timezone.utc) < datetime.now(timezone.utc):
        raise HTTPException(status_code=401, detail="Session expired")

    return {"login": row["login"], "user_id": row["user_id"]}


@router.post("/logout")
def logout():
    response = JSONResponse({"status": "logged out"})
    response.delete_cookie("session")
    return response
