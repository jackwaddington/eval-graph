import os
from datetime import datetime, timezone

import httpx
from fastapi import APIRouter, Cookie, HTTPException

from .db import get_conn

router = APIRouter(prefix="/api/graph")

AIRFLOW_URL = "http://airflow:8080"
AIRFLOW_USER = "admin"
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_ADMIN_PASSWORD", "admin")
CACHE_MAX_AGE_DAYS = 7


def _get_session(session_token: str) -> dict:
    """Resolve session cookie → {login, user_id}. Raises 401 if invalid."""
    if not session_token:
        raise HTTPException(status_code=401, detail="Not authenticated")
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT login, user_id, expires_at FROM sessions WHERE token = %s",
                (session_token,),
            )
            row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=401, detail="Invalid session")
    if row["expires_at"].replace(tzinfo=timezone.utc) < datetime.now(timezone.utc):
        raise HTTPException(status_code=401, detail="Session expired")
    return {"login": row["login"], "user_id": row["user_id"]}


async def _trigger_dag(login: str, user_id: int):
    """Call Airflow REST API to trigger ingest_user DAG."""
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"{AIRFLOW_URL}/api/v1/dags/ingest_user/dagRuns",
            json={"conf": {"login": login, "user_id": user_id}},
            auth=(AIRFLOW_USER, AIRFLOW_PASSWORD),
        )
    if resp.status_code not in (200, 409):  # 409 = already running
        raise HTTPException(status_code=500, detail=f"Failed to trigger DAG: {resp.text}")
    return resp.json()


@router.get("/{login}/status")
def graph_status(login: str, session: str = Cookie(default=None)):
    _get_session(session)
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, generated_at FROM graph_cache WHERE login = %s",
                (login,),
            )
            row = cur.fetchone()
    if not row:
        return {"status": "not_started"}
    return {"status": row["status"], "generated_at": row["generated_at"]}


@router.get("/{login}")
def get_graph(login: str, session: str = Cookie(default=None)):
    _get_session(session)
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT graph_json, status FROM graph_cache WHERE login = %s",
                (login,),
            )
            row = cur.fetchone()
    if not row or row["status"] != "ready":
        raise HTTPException(status_code=404, detail="Graph not ready")
    return row["graph_json"]


@router.post("/{login}/refresh")
async def refresh_graph(login: str, session: str = Cookie(default=None)):
    sess = _get_session(session)
    if sess["login"] != login:
        raise HTTPException(status_code=403, detail="Cannot refresh another user's graph")

    # Mark as pending before triggering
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

    await _trigger_dag(login, sess["user_id"])
    return {"status": "pending"}
