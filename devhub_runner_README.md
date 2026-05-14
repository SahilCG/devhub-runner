# DevHub Runner — Backend

Lightweight FastAPI service that clones a GitHub repo, installs dependencies,
runs the Python entry point, and **streams stdout/stderr** back to your DevHub
UI via Server-Sent Events (SSE).

---

## Quick start locally

```bash
pip install -r requirements.txt
uvicorn main:app --reload
# → http://localhost:8000
```

## Environment variables

| Variable       | Default | Description                                      |
|----------------|---------|--------------------------------------------------|
| `GITHUB_TOKEN` | *(none)*| GitHub PAT — raises rate limit to 5 000 req/hr  | 
| `MAX_RUNTIME`  | `60`    | Seconds before the child process is killed       |
| `PORT`         | `8000`  | Set automatically by Railway / Render            |


## API

### `GET /run`
Streams execution as SSE events.

| Param        | Required | Default  | Description                                    |
|--------------|----------|----------|------------------------------------------------|
| `repo`       | ✅       | —        | `owner/repo` e.g. `psf/requests`              |
| `branch`     | ❌       | `main`   | Branch or tag                                  |
| `entrypoint` | ❌       | auto     | Relative path to `.py` file                   |
| `args`       | ❌       | *(none)* | CLI args passed to the script                  |

**Event types streamed:**

```json
{"type": "status", "line": "Cloning repo…"}
{"type": "stdout", "line": "Hello world"}
{"type": "stderr", "line": "Traceback…"}
{"type": "exit",   "code": 0}
{"type": "error",  "line": "repo not found"}
```

### `GET /repo`
Returns GitHub metadata for a repo (used by the project details page).

### `GET /health`
Returns `{"status": "ok"}`.

---

## Deploy to Railway (recommended — free tier)

```bash
npm i -g @railway/cli
railway login
railway init        # inside this folder
railway up
```

Set `GITHUB_TOKEN` in the Railway dashboard → Variables.

## Deploy to Render

1. Push this folder to a GitHub repo.  
2. Create a new **Web Service** on render.com → connect the repo.  
3. Build command: `pip install -r requirements.txt`  
4. Start command: `uvicorn main:app --host 0.0.0.0 --port $PORT`  
5. Add env var `GITHUB_TOKEN` in the Render dashboard.

---

## Security notes

- Each run gets a **fresh isolated `tempdir`** that is deleted after execution.  
- Set `MAX_RUNTIME` to cap runaway scripts.  
- In production, add auth (API key header) so only your UI can call `/run`.  
- Tighten `allow_origins` in CORS to your DevHub domain.
