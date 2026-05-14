"""
DevHub Runner — FastAPI backend
Clones a GitHub repo, installs dependencies, runs the entry point,
and streams stdout/stderr back to the UI via Server-Sent Events (SSE).

Deploy free on:
  Railway  → railway up
  Render   → connect repo, set start command: uvicorn main:app --host 0.0.0.0 --port $PORT
  Fly.io   → fly launch
"""

import asyncio
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import httpx
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

app = FastAPI(title="DevHub Runner", version="1.0.0")

# ── CORS: allow your DevHub UI origin ──────────────────────────────────────
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],          # tighten to your domain in production
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")   # optional: raises rate limits
MAX_RUNTIME  = int(os.getenv("MAX_RUNTIME", "60"))  # seconds before kill


# ── Helpers ────────────────────────────────────────────────────────────────

def _gh_headers() -> dict:
    h = {"Accept": "application/vnd.github+json"}
    if GITHUB_TOKEN:
        h["Authorization"] = f"Bearer {GITHUB_TOKEN}"
    return h


async def _stream_process(proc: asyncio.subprocess.Process):
    """Yield stdout/stderr lines as SSE-formatted strings."""
    async def read_stream(stream, tag: str):
        async for line in stream:
            text = line.decode(errors="replace").rstrip("\n")
            payload = json.dumps({"type": tag, "line": text})
            yield f"data: {payload}\n\n"

    # Interleave stdout + stderr
    stdout_gen = read_stream(proc.stdout, "stdout")
    stderr_gen = read_stream(proc.stderr, "stderr")

    stdout_done = False
    stderr_done = False

    # Simple round-robin drain
    async for chunk in stdout_gen:
        yield chunk
    async for chunk in stderr_gen:
        yield chunk


# ── Main endpoint ──────────────────────────────────────────────────────────

@app.get("/run")
async def run_project(
    repo: str  = Query(...,  description="owner/repo  e.g. torvalds/linux"),
    branch: str = Query("main", description="branch or tag to clone"),
    entrypoint: str = Query("",  description="relative path to .py file; auto-detected if blank"),
    args: str   = Query("",  description="CLI args passed to the script"),
):
    """
    Streams execution output as Server-Sent Events.

    Event shapes
    ------------
    {"type": "status",  "line": "..."}   — lifecycle messages
    {"type": "stdout",  "line": "..."}   — script stdout
    {"type": "stderr",  "line": "..."}   — script stderr
    {"type": "exit",    "code": N}       — process exit code
    {"type": "error",   "line": "..."}   — runner-level error
    """

    async def event_stream():
        workdir = tempfile.mkdtemp(prefix="devhub_")
        try:
            # ── 1. Resolve default branch if needed ──────────────────────
            owner, name = repo.split("/", 1)
            resolved_branch = branch

            if branch == "main":
                async with httpx.AsyncClient() as client:
                    r = await client.get(
                        f"https://api.github.com/repos/{owner}/{name}",
                        headers=_gh_headers(), timeout=10
                    )
                if r.status_code == 200:
                    resolved_branch = r.json().get("default_branch", "main")
                elif r.status_code == 404:
                    yield f"data: {json.dumps({'type':'error','line':f'Repo {repo} not found or is private.'})}\n\n"
                    return

            # ── 2. Clone ──────────────────────────────────────────────────
            clone_url = f"https://github.com/{repo}.git"
            if GITHUB_TOKEN:
                clone_url = f"https://{GITHUB_TOKEN}@github.com/{repo}.git"

            yield f"data: {json.dumps({'type':'status','line':f'Cloning {repo} @ {resolved_branch}…'})}\n\n"

            clone_proc = await asyncio.create_subprocess_exec(
                "git", "clone", "--depth=1", "--branch", resolved_branch,
                clone_url, workdir,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            _, clone_err = await asyncio.wait_for(clone_proc.communicate(), timeout=60)
            if clone_proc.returncode != 0:
                msg = clone_err.decode(errors="replace").strip()
                yield f"data: {json.dumps({'type':'error','line':f'Clone failed: {msg}'})}\n\n"
                return

            yield f"data: {json.dumps({'type':'status','line':'Clone complete.'})}\n\n"

            # ── 3. Detect entrypoint ──────────────────────────────────────
            candidates = ["main.py", "app.py", "run.py", "src/main.py", "src/app.py"]
            entry_path: Path | None = None

            if entrypoint:
                p = Path(workdir) / entrypoint
                entry_path = p if p.exists() else None
            else:
                for c in candidates:
                    p = Path(workdir) / c
                    if p.exists():
                        entry_path = p
                        break

            if entry_path is None:
                # Last resort: first .py file found
                py_files = list(Path(workdir).rglob("*.py"))
                if py_files:
                    entry_path = py_files[0]
                else:
                    yield f"data: {json.dumps({'type':'error','line':'No Python file found in repo.'})}\n\n"
                    return

            rel_entry = str(entry_path.relative_to(workdir))
            yield f"data: {json.dumps({'type':'status','line':f'Entry point: {rel_entry}'})}\n\n"

            # ── 4. Install dependencies ───────────────────────────────────
            req_file = Path(workdir) / "requirements.txt"
            if req_file.exists():
                yield f"data: {json.dumps({'type':'status','line':'Installing dependencies…'})}\n\n"
                pip_proc = await asyncio.create_subprocess_exec(
                    sys.executable, "-m", "pip", "install", "-r", str(req_file),
                    "--quiet", "--no-cache-dir",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    cwd=workdir,
                )
                pip_out, pip_err = await asyncio.wait_for(pip_proc.communicate(), timeout=120)
                if pip_proc.returncode != 0:
                    msg = pip_err.decode(errors="replace").strip()
                    yield f"data: {json.dumps({'type':'error','line':f'pip failed: {msg}'})}\n\n"
                    return
                yield f"data: {json.dumps({'type':'status','line':'Dependencies installed.'})}\n\n"

            # ── 5. Execute ────────────────────────────────────────────────
            cmd = [sys.executable, str(entry_path)]
            if args.strip():
                cmd += args.strip().split()

            # yield f"data: {json.dumps({'type':'status','line':f'Running: {\" \".join(cmd)}'})}\n\n"
            yield f"data: {json.dumps({'type': 'status','line': 'Running: ' + ' '.join(cmd)})}\n\n"

            run_proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=workdir,
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
            )

            try:
                # Stream stdout + stderr concurrently
                async def pipe_stream(stream, tag):
                    async for line in stream:
                        text = line.decode(errors="replace").rstrip("\n")
                        yield f"data: {json.dumps({'type': tag, 'line': text})}\n\n"

                async def merge_streams():
                    stdout_q: list[str] = []
                    stderr_q: list[str] = []

                    async def drain_stdout():
                        async for line in run_proc.stdout:
                            stdout_q.append(line.decode(errors="replace").rstrip("\n"))

                    async def drain_stderr():
                        async for line in run_proc.stderr:
                            stderr_q.append(line.decode(errors="replace").rstrip("\n"))

                    await asyncio.gather(drain_stdout(), drain_stderr())
                    return stdout_q, stderr_q

                # Use asyncio.wait to stream with timeout
                stdout_lines = []
                stderr_lines = []

                async def read_stdout():
                    async for raw in run_proc.stdout:
                        stdout_lines.append(raw.decode(errors="replace").rstrip("\n"))

                async def read_stderr():
                    async for raw in run_proc.stderr:
                        stderr_lines.append(raw.decode(errors="replace").rstrip("\n"))

                await asyncio.wait_for(
                    asyncio.gather(read_stdout(), read_stderr()),
                    timeout=MAX_RUNTIME
                )

                # Emit collected lines
                for l in stdout_lines:
                    yield f"data: {json.dumps({'type':'stdout','line':l})}\n\n"
                for l in stderr_lines:
                    yield f"data: {json.dumps({'type':'stderr','line':l})}\n\n"

                await run_proc.wait()
                code = run_proc.returncode

            except asyncio.TimeoutError:
                run_proc.kill()
                yield f"data: {json.dumps({'type':'error','line':f'Killed after {MAX_RUNTIME}s timeout.'})}\n\n"
                code = -1

            yield f"data: {json.dumps({'type':'exit','code':code})}\n\n"

        except Exception as exc:
            yield f"data: {json.dumps({'type':'error','line':str(exc)})}\n\n"
        finally:
            shutil.rmtree(workdir, ignore_errors=True)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",   # disable Nginx buffering
        },
    )


# ── Health check ───────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {"status": "ok"}


# ── Repo metadata (used by the UI for project details) ─────────────────────
@app.get("/repo")
async def repo_info(repo: str = Query(...)):
    async with httpx.AsyncClient() as client:
        r = await client.get(
            f"https://api.github.com/repos/{repo}",
            headers=_gh_headers(), timeout=10
        )
        if r.status_code != 200:
            return {"error": "repo not found"}
        data = r.json()

        # Also fetch languages + latest commit
        lang_r = await client.get(data["languages_url"], headers=_gh_headers(), timeout=10)
        languages = list(lang_r.json().keys()) if lang_r.status_code == 200 else []

        commits_r = await client.get(
            f"https://api.github.com/repos/{repo}/commits",
            params={"per_page": 1}, headers=_gh_headers(), timeout=10
        )
        last_commit = {}
        if commits_r.status_code == 200 and commits_r.json():
            c = commits_r.json()[0]
            last_commit = {
                "sha": c["sha"][:7],
                "message": c["commit"]["message"].splitlines()[0],
                "author": c["commit"]["author"]["name"],
                "date": c["commit"]["author"]["date"],
            }

    return {
        "name": data["name"],
        "full_name": data["full_name"],
        "description": data.get("description", ""),
        "stars": data["stargazers_count"],
        "forks": data["forks_count"],
        "default_branch": data["default_branch"],
        "language": data.get("language", ""),
        "languages": languages,
        "topics": data.get("topics", []),
        "last_commit": last_commit,
        "html_url": data["html_url"],
    }
