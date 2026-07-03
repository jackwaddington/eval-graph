# eval-graph — Architecture Specification

**Author:** Jack Waddington  
**Repo:** github.com/jackwaddington/eval-graph  
**Purpose:** A tool that lets any 42 Network student visualise their own evaluation network — who evaluated them, who they evaluated, and how those connections form a graph over time.

---

## Vision

Any 42 student visits the site, logs in with their 42 account via OAuth, and sees a force-directed graph of their academic journey. Nodes are people. Edges are evaluations. The graph builds over time via a slider. No names shown by default — anonymised but explorable on hover.

The tool is personal, ethical, and publishable. Data is fetched on behalf of the authenticated user — their data, their graph.

---

## User Flow

```
1. User visits eval-graph (hosted at home via Cloudflare Tunnel)
2. Clicks "Login with 42"
3. 42 OAuth redirect → user grants permission
4. App receives auth token
5. "Building your graph..." screen shown
6. Ingestion job triggered (fetch scale_teams as_corrector + as_corrected)
7. Graph processed and cached
8. User sees their visualisation
9. Returning users served from cache (refreshed weekly)
```

---

## Architecture

```
Internet
    │
Cloudflare Tunnel (free, no ports exposed)
    │
nginx (reverse proxy, SSL termination)
    │
    ├── /          → Frontend (static HTML/JS)
    ├── /api/      → FastAPI backend
    └── /airflow/  → Airflow UI (protected)

PostgreSQL
    └── shared database for all services

Airflow
    └── DAG: ingest_user
        ├── fetch_scale_teams_as_corrector
        ├── fetch_scale_teams_as_corrected
        ├── process_graph
        └── update_cache
```

---

## Services

### 1. Ingester
**Language:** Python  
**Trigger:** Airflow DAG, called by FastAPI on new user login  
**Responsibility:** Hit the 42 API, store raw data

```
Input:  42 user token + login
Output: raw scale_teams stored in PostgreSQL

Rate limiting: 0.6s delay between calls
Pagination:    page[size]=100, loop until empty
Token refresh: every 90 minutes
Error handling: 429 → read Retry-After header → sleep → retry
```

**Endpoints used:**
```
GET /v2/users/:login
GET /v2/users/:id/scale_teams/as_corrector
GET /v2/users/:id/scale_teams/as_corrected
GET /v2/users/:id/projects_users?filter[project_id]=1337
```

---

### 2. Processor
**Language:** Python  
**Trigger:** Airflow DAG, runs after ingester completes  
**Responsibility:** Transform raw data into graph structure

```
Input:  raw scale_teams from PostgreSQL
Output: graph JSON stored in graph_cache table

Steps:
  1. Build node list (users involved in scale_teams)
  2. Build edge list (corrector → corrected, with timestamps)
  3. Compute per-node stats (degree, first_at, last_at, completed)
  4. Anonymise (hash login → stable anonymous ID)
  5. Store graph JSON to cache
```

**Anonymisation toggle:**
```python
ANONYMISE = os.getenv("ANONYMISE", "true") == "true"
# When True:  login → SHA256(login)[:8]
# When False: login shown (staff/personal mode)
```

---

### 3. FastAPI Backend
**Language:** Python  
**Framework:** FastAPI  
**Responsibility:** OAuth flow, job triggering, serving graph data

**Endpoints:**
```
GET  /api/auth/login          → redirect to 42 OAuth
GET  /api/auth/callback       → handle OAuth callback, issue session
GET  /api/graph/:login        → return cached graph JSON
GET  /api/graph/:login/status → check if graph is ready (pending/ready/failed)
POST /api/graph/:login/refresh → trigger re-ingestion
GET  /api/stats/:login        → summary stats (node count, edge count, etc.)
```

**Session handling:** JWT token, httpOnly cookie  
**Cache policy:** Serve from cache if < 7 days old, else trigger refresh

---

### 4. Airflow
**Responsibility:** Orchestrate ingestion and processing jobs

**DAG: ingest_user**
```python
trigger: API call from FastAPI
tasks:
  1. fetch_corrector_teams   (ingester)
  2. fetch_corrected_teams   (ingester)
  3. fetch_completion_status (ingester)
  4. process_graph           (processor)
  5. update_cache_status     (mark as ready)
```

**DAG: refresh_stale_graphs**
```
trigger: weekly cron
task:    find graphs older than 7 days, re-trigger ingest_user per login
```

---

### 5. Frontend
**Language:** Vanilla HTML/JS (no framework dependency)  
**Hosting:** Served by nginx from the same VM  
**Responsibility:** Login flow, visualisation, stats

**Pages:**
```
/           Landing page — "Visualise your 42 journey"
            Login with 42 button
            
/graph      Visualisation page
            Force-directed graph (Canvas 2D)
            Time slider (first eval → last eval)
            Stats panel (nodes, edges, completion rate)
            Export PNG button
            
/loading    "Building your graph..." polling screen
            Polls GET /api/graph/:login/status every 3s
            Redirects to /graph when ready
```

**Visualisation:**
```
Nodes:
  - You (logged in user) → accent colour, larger, centre
  - Completed ft_transcendence → white/bright
  - Active → blue
  - Blackholed (>120 days inactive, not completed) → dark/faded

Edges:
  - Weighted by number of shared evaluations
  - Appear at their first_at timestamp on the slider

Hover:
  - Anonymous ID
  - Status (completed / active / blackholed)
  - First seen → last seen dates
  - Eval count
```

---

## Database Schema

```sql
-- Users seen across all ingestions
CREATE TABLE users (
    id          INTEGER PRIMARY KEY,
    login       TEXT NOT NULL,
    completed   BOOLEAN DEFAULT FALSE,
    ingested_at TIMESTAMP DEFAULT NOW()
);

-- Raw evaluation sessions
CREATE TABLE scale_teams (
    id           INTEGER PRIMARY KEY,
    corrector_id INTEGER REFERENCES users(id),
    project_name TEXT,
    project_id   INTEGER,
    final_mark   INTEGER,
    flag_name    TEXT,
    flag_positive BOOLEAN,
    comment      TEXT,
    feedback     TEXT,
    begin_at     TIMESTAMP,
    filled_at    TIMESTAMP,
    created_at   TIMESTAMP,
    ingested_at  TIMESTAMP DEFAULT NOW()
);

-- Who was evaluated in each session
CREATE TABLE scale_team_correcteds (
    scale_team_id INTEGER REFERENCES scale_teams(id),
    user_id       INTEGER REFERENCES users(id),
    PRIMARY KEY (scale_team_id, user_id)
);

-- Per-user graph cache
CREATE TABLE graph_cache (
    login        TEXT PRIMARY KEY,
    graph_json   JSONB NOT NULL,
    generated_at TIMESTAMP DEFAULT NOW(),
    status       TEXT DEFAULT 'pending'
    -- status: pending | ready | failed
);

-- OAuth sessions
CREATE TABLE sessions (
    token      TEXT PRIMARY KEY,
    login      TEXT NOT NULL,
    api_token  TEXT NOT NULL,  -- 42 API token, encrypted
    expires_at TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);
```

---

## Infrastructure

```
Proxmox VM (192.168.0.32)
├── Docker Compose
│   ├── postgres      (port 5432, internal only)
│   ├── fastapi       (port 8000, internal only)
│   ├── airflow       (port 8080, internal only)
│   └── nginx         (port 80/443, exposed to Cloudflare Tunnel)
└── Cloudflare Tunnel (outbound only, no router config needed)

Domain: eval-graph.dev (or similar, ~€10/year)
SSL:    Cloudflare (automatic, free)
```

**docker-compose.yml structure:**
```yaml
services:
  postgres:
  fastapi:     depends_on: postgres
  airflow:     depends_on: postgres
  nginx:       depends_on: fastapi
  cloudflared: depends_on: nginx
```

---

## Environment Variables

```bash
# 42 API
FORTY_TWO_CLIENT_ID=
FORTY_TWO_CLIENT_SECRET=
FORTY_TWO_REDIRECT_URI=https://eval-graph.dev/api/auth/callback

# Database
DB_HOST=postgres
DB_NAME=evalgraph
DB_USER=evalgraph
DB_PASSWORD=

# App
JWT_SECRET=
ANONYMISE=true
SESSION_EXPIRE_HOURS=24

# Cloudflare
CLOUDFLARE_TUNNEL_TOKEN=
```

---

## Build Order for Claude Code

```
Phase 1 — Foundation
  [ ] Docker Compose skeleton (postgres, fastapi, nginx)
  [ ] Database schema migration
  [ ] FastAPI skeleton with health check

Phase 2 — Auth
  [ ] 42 OAuth flow (login + callback)
  [ ] JWT session management
  [ ] Auth middleware

Phase 3 — Ingestion
  [ ] Port existing ingest.py into FastAPI background task
  [ ] Airflow DAG for ingest_user
  [ ] graph_cache table + status polling endpoint

Phase 4 — Processor
  [ ] Port existing graph.py into processor service
  [ ] Anonymisation layer
  [ ] Store to graph_cache

Phase 5 — Frontend
  [ ] Landing page with OAuth button
  [ ] Loading/polling screen
  [ ] Visualiser (port existing hive_final.html)
  [ ] Stats panel

Phase 6 — Infrastructure  
  [ ] Cloudflare Tunnel setup
  [ ] nginx config
  [ ] Domain + SSL
  [ ] Airflow refresh DAG (weekly stale refresh)

Phase 7 — Polish
  [ ] Error handling throughout
  [ ] Rate limit monitoring
  [ ] README + documentation
  [ ] Public launch
```

---

## Ethical Framework

- Users authenticate with their own 42 account — they consent to fetching their own data
- No bulk collection of other users' eval histories
- Anonymisation on by default — logins hashed, not displayed
- Data retained for 7 days then refreshed — no permanent personal data store
- ToS compliant — data fetched on behalf of authenticated user for their own use
- Open source — anyone can audit what the tool does with their data

---

## Notes for Claude Code Session

- Existing working code lives in `~/eval-graph/src/`
- `ingest.py` and `ingest_cohort.py` are working reference implementations
- `graph.py` produces the graph JSON the visualiser consumes
- `hive_final.html` is the working visualiser — port this to the frontend
- PostgreSQL already running on the VM with schema in place
- Python venv at `~/eval-graph/venv/`
- All credentials in `~/eval-graph/.env`