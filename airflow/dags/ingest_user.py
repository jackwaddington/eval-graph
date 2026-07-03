"""
DAG: ingest_user

Triggered by FastAPI with conf = {"login": "...", "user_id": ...}

Tasks:
  1. fetch_corrector_teams   — scale_teams as_corrector
  2. fetch_corrected_teams   — scale_teams as_corrected
  3. fetch_completion_status — ft_transcendence validation per user seen
  4. process_graph           — build graph JSON, write to graph_cache
  5. mark_ready              — set graph_cache.status = 'ready'
"""

import os
import time
import hashlib
import json
from datetime import datetime, timezone

import psycopg2
import httpx
from airflow import DAG
from airflow.operators.python import PythonOperator

DB_CONN = {
    "host": os.getenv("DB_HOST"),
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
}

TRANSCENDENCE_ID = 1337
DELAY = 0.6


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def get_conn():
    return psycopg2.connect(**DB_CONN)


def get_user_api_token(login: str) -> str:
    """Fetch the most recent valid 42 API token for this user from sessions."""
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT api_token FROM sessions
                WHERE login = %s AND expires_at > NOW()
                ORDER BY created_at DESC LIMIT 1
                """,
                (login,),
            )
            row = cur.fetchone()
    if not row:
        raise ValueError(f"No valid session token for {login}")
    return row[0]


def api_get(token: str, url: str, params: dict = None) -> list | dict:
    time.sleep(DELAY)
    r = httpx.get(url, headers={"Authorization": f"Bearer {token}"}, params=params or {})
    if r.status_code == 429:
        wait = int(r.headers.get("Retry-After", 60))
        print(f"Rate limited — sleeping {wait}s")
        time.sleep(wait)
        return api_get(token, url, params)
    r.raise_for_status()
    return r.json()


def get_all_pages(token: str, url: str) -> list:
    results = []
    page = 1
    while True:
        print(f"  page {page}...")
        data = api_get(token, url, {"page[size]": 100, "page[number]": page})
        if not data:
            break
        results.extend(data)
        if len(data) < 100:
            break
        page += 1
    return results


def upsert_user(cur, user: dict):
    cur.execute(
        """
        INSERT INTO users (id, login, displayname)
        VALUES (%s, %s, %s)
        ON CONFLICT (id) DO UPDATE
        SET login = EXCLUDED.login,
            displayname = EXCLUDED.displayname
        """,
        (user["id"], user["login"], user.get("displayname", user["login"])),
    )


def upsert_scale_team(cur, st: dict, corrector_id: int | None):
    team = st.get("team") or {}
    project_id = team.get("project_id")
    project_name = None
    if team.get("project_gitlab_path"):
        project_name = team["project_gitlab_path"].split("/")[-1]
    flag = st.get("flag") or {}
    cur.execute(
        """
        INSERT INTO scale_teams
            (id, corrector_id, project_name, project_id, final_mark,
             flag_name, flag_positive, comment, feedback, begin_at, filled_at, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (id) DO NOTHING
        """,
        (
            st["id"], corrector_id, project_name, project_id,
            st.get("final_mark"),
            flag.get("name"), flag.get("positive"),
            st.get("comment"), st.get("feedback"),
            st.get("begin_at"), st.get("filled_at"), st.get("created_at"),
        ),
    )


def store_scale_teams(scale_teams: list):
    with get_conn() as conn:
        with conn.cursor() as cur:
            for st in scale_teams:
                corrector = st.get("corrector") or {}
                if corrector:
                    upsert_user(cur, corrector)
                for corrected in st.get("correcteds", []):
                    upsert_user(cur, corrected)
                upsert_scale_team(cur, st, corrector.get("id") if corrector else None)
                for corrected in st.get("correcteds", []):
                    cur.execute(
                        """
                        INSERT INTO scale_team_correcteds (scale_team_id, user_id)
                        VALUES (%s, %s) ON CONFLICT DO NOTHING
                        """,
                        (st["id"], corrected["id"]),
                    )
        conn.commit()


# ---------------------------------------------------------------------------
# Task functions
# ---------------------------------------------------------------------------

def fetch_corrector_teams(login: str, user_id: int, **_):
    print(f"Fetching scale_teams as_corrector for {login} ({user_id})")
    token = get_user_api_token(login)
    teams = get_all_pages(token, f"https://api.intra.42.fr/v2/users/{user_id}/scale_teams/as_corrector")
    print(f"  {len(teams)} evaluations given")
    store_scale_teams(teams)


def fetch_corrected_teams(login: str, user_id: int, **_):
    print(f"Fetching scale_teams as_corrected for {login} ({user_id})")
    token = get_user_api_token(login)
    teams = get_all_pages(token, f"https://api.intra.42.fr/v2/users/{user_id}/scale_teams/as_corrected")
    print(f"  {len(teams)} evaluations received")
    store_scale_teams(teams)


def fetch_completion_status(login: str, **_):
    """Check ft_transcendence completion for every user in the DB."""
    print("Fetching ft_transcendence completion for all users...")
    token = get_user_api_token(login)
    token_time = time.time()

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, login FROM users ORDER BY id")
            users = cur.fetchall()

    print(f"  {len(users)} users to check")

    with get_conn() as conn:
        with conn.cursor() as cur:
            for i, (uid, ulogin) in enumerate(users):
                # Refresh token every 90 mins
                if time.time() - token_time > 5400:
                    print("  Refreshing token...")
                    token = get_user_api_token(login)
                    token_time = time.time()

                data = api_get(
                    token,
                    f"https://api.intra.42.fr/v2/users/{uid}/projects_users",
                    {"filter[project_id]": TRANSCENDENCE_ID},
                )
                validated = any(p.get("validated?") for p in data)
                cur.execute(
                    "UPDATE users SET completed = %s WHERE id = %s",
                    (validated, uid),
                )
                if (i + 1) % 50 == 0:
                    conn.commit()
                    print(f"  {i + 1}/{len(users)} checked...")
        conn.commit()
    print("  Completion status done.")


def process_graph(login: str, user_id: int, **_):
    """Build graph JSON from DB and write to graph_cache."""
    print(f"Processing graph for {login}")
    anonymise = os.getenv("ANONYMISE", "true") == "true"

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, login, completed FROM users")
            user_rows = cur.fetchall()

            cur.execute(
                """
                SELECT st.id, st.corrector_id, st.final_mark,
                       st.project_name, st.flag_positive, st.begin_at
                FROM scale_teams st
                WHERE st.corrector_id IS NOT NULL
                """
            )
            scale_teams = cur.fetchall()

            cur.execute("SELECT scale_team_id, user_id FROM scale_team_correcteds")
            correcteds = cur.fetchall()

    users_map = {row[0]: row[1] for row in user_rows}
    completers = {row[0] for row in user_rows if row[2]}

    corrected_map = {}
    for st_id, uid in correcteds:
        corrected_map.setdefault(st_id, []).append(uid)

    # Build node activity windows
    node_first = {}
    node_last = {}
    active_users = set()

    for st_id, corrector_id, mark, project, positive, begin_at in scale_teams:
        if begin_at is None:
            continue
        ts = begin_at.isoformat()
        for uid in [corrector_id] + corrected_map.get(st_id, []):
            active_users.add(uid)
            if uid not in node_first or ts < node_first[uid]:
                node_first[uid] = ts
            if uid not in node_last or ts > node_last[uid]:
                node_last[uid] = ts

    # Build edges
    edge_map = {}
    for st_id, corrector_id, mark, project, positive, begin_at in scale_teams:
        if corrector_id is None or begin_at is None:
            continue
        for corrected_id in corrected_map.get(st_id, []):
            if corrected_id == corrector_id:
                continue
            key = (min(corrector_id, corrected_id), max(corrector_id, corrected_id))
            ts = begin_at.isoformat()
            if key not in edge_map:
                edge_map[key] = {"first_at": ts, "last_at": ts, "weight": 0, "events": []}
            if ts < edge_map[key]["first_at"]:
                edge_map[key]["first_at"] = ts
            if ts > edge_map[key]["last_at"]:
                edge_map[key]["last_at"] = ts
            edge_map[key]["weight"] += 1
            edge_map[key]["events"].append({"at": ts, "project": project, "mark": mark})

    def node_id(uid: int) -> str:
        raw = users_map.get(uid, str(uid))
        if anonymise:
            return hashlib.sha256(raw.encode()).hexdigest()[:8]
        return raw

    nodes = [
        {
            "id": node_id(uid),
            "is_me": uid == user_id,
            "completed": uid in completers,
            "first_at": node_first.get(uid),
            "last_at": node_last.get(uid),
        }
        for uid in active_users
    ]

    edges = [
        {
            "source": node_id(u),
            "target": node_id(v),
            "weight": data["weight"],
            "first_at": data["first_at"],
            "last_at": data["last_at"],
            "events": sorted(data["events"], key=lambda x: x["at"]),
        }
        for (u, v), data in edge_map.items()
    ]

    graph_json = {"nodes": nodes, "edges": edges}

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO graph_cache (login, graph_json, status, generated_at)
                VALUES (%s, %s, 'processing', NOW())
                ON CONFLICT (login) DO UPDATE
                SET graph_json = EXCLUDED.graph_json,
                    status = 'processing',
                    generated_at = NOW()
                """,
                (login, json.dumps(graph_json)),
            )
        conn.commit()

    print(f"  Graph: {len(nodes)} nodes, {len(edges)} edges")


def mark_ready(login: str, **_):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE graph_cache SET status = 'ready' WHERE login = %s",
                (login,),
            )
        conn.commit()
    print(f"Graph cache marked ready for {login}")


def mark_failed(login: str, **_):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE graph_cache SET status = 'failed' WHERE login = %s",
                (login,),
            )
        conn.commit()
    print(f"Graph cache marked failed for {login}")


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

with DAG(
    dag_id="ingest_user",
    schedule=None,  # triggered via API only
    catchup=False,
    tags=["eval-graph"],
) as dag:

    def _task(fn, task_id):
        return PythonOperator(
            task_id=task_id,
            python_callable=fn,
            op_kwargs={
                "login": "{{ dag_run.conf['login'] }}",
                "user_id": "{{ dag_run.conf['user_id'] }}",
            },
        )

    t_corrector  = _task(fetch_corrector_teams,   "fetch_corrector_teams")
    t_corrected  = _task(fetch_corrected_teams,    "fetch_corrected_teams")
    t_completion = _task(fetch_completion_status,  "fetch_completion_status")
    t_process    = _task(process_graph,            "process_graph")
    t_ready      = _task(mark_ready,               "mark_ready")

    [t_corrector, t_corrected] >> t_completion >> t_process >> t_ready
