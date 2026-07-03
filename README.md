# eval-graph

Visualise your 42 Network evaluation history as a force-directed graph. See who you evaluated, who evaluated you, and how those connections built up over time.

**[eval-graph.dev](https://eval-graph.dev)**

---

## What it does

Any 42 student logs in with their 42 account via OAuth and sees a force-directed graph of their academic journey. Nodes are people. Edges are evaluations. A time slider lets you replay how the graph built up over your time at 42.

Names are anonymised by default — logins are hashed, not shown. Hover a node to see its anonymous ID, status (active / completed / blackholed), and eval count.

---

## Architecture

```text
Internet → Cloudflare Tunnel → nginx → FastAPI backend
                                     → Frontend (static)
                                     → Airflow UI

PostgreSQL — shared database for all services
Airflow    — orchestrates ingestion and graph processing
```

All services run in Docker Compose on a self-hosted Proxmox VM.

---

## Stack

| Layer         | Technology                        |
|---------------|-----------------------------------|
| Frontend      | Vanilla HTML/JS, Canvas 2D        |
| Backend       | Python, FastAPI                   |
| Orchestration | Apache Airflow                    |
| Database      | PostgreSQL 16                     |
| Proxy         | nginx                             |
| Tunnel        | Cloudflare Tunnel (no open ports) |
| Auth          | 42 OAuth2, JWT (httpOnly cookie)  |

---

## How it works

1. User logs in with their 42 account
2. App fetches their evaluation history from the 42 API (scale_teams as corrector + as corrected)
3. Graph is built: nodes = people, edges = evaluations, weighted by count
4. Graph is cached and served — returning users see their graph instantly
5. Cache refreshes weekly

Data is fetched on behalf of the authenticated user using their own OAuth token — no bulk collection.

---

## Running locally

```bash
cp .env.example .env
# Fill in .env with your 42 API credentials and secrets

docker compose up --build
```

Visit `http://localhost` for the frontend, `http://localhost/api/health` to verify the backend.

### Environment variables

| Variable                  | Description                                             |
|---------------------------|---------------------------------------------------------|
| `FORTY_TWO_CLIENT_ID`     | 42 OAuth application client ID                          |
| `FORTY_TWO_CLIENT_SECRET` | 42 OAuth application client secret                      |
| `FORTY_TWO_REDIRECT_URI`  | OAuth callback URL                                      |
| `DB_PASSWORD`             | PostgreSQL password                                     |
| `JWT_SECRET`              | Secret for signing session tokens                       |
| `ANONYMISE`               | `true` to hash logins (default), `false` for staff mode |
| `CLOUDFLARE_TUNNEL_TOKEN` | Cloudflare Tunnel token for public access               |
| `AIRFLOW_ADMIN_PASSWORD`  | Airflow web UI admin password                           |

---

## Project structure

```
eval-graph/
├── backend/          FastAPI app
│   ├── app/
│   │   └── main.py
│   ├── Dockerfile
│   └── requirements.txt
├── airflow/          Airflow orchestration
│   ├── dags/
│   ├── Dockerfile
│   └── entrypoint.sh
├── frontend/         Static HTML/JS
├── nginx/            Reverse proxy config
├── db/               Database schema
│   └── init.sql
├── docker-compose.yml
└── .env.example
```

---

## Ethical notes

- Users authenticate with their own 42 account — they consent to fetching their own data
- No bulk collection of other users' eval histories
- Anonymisation on by default
- Data cached for 7 days then refreshed — no permanent personal data store
- Open source — anyone can audit what the tool does with their data

---

## Author

Jack Waddington — [github.com/jackwaddington](https://github.com/jackwaddington)
