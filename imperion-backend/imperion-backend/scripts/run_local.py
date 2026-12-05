"""Run the whole stack without Docker (Windows, macOS or Linux).

Starts PostgreSQL 15+ (from PG_BIN, data in .local/pgdata), a Redis-compatible
server (fakeredis), Alembic migrations, the demo seed, mock services, the API,
a Celery worker and Celery Beat. Connection URLs are passed as environment
variables, which override .env.

    python scripts/run_local.py            # start everything; Ctrl+C stops it
    python scripts/run_local.py --test     # start everything, run pytest -v, stop
    python scripts/run_local.py --test -- tests/unit   # extra pytest args after --
"""
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LOCAL = ROOT / ".local"
LOGS = LOCAL / "logs"
PY = sys.executable
EXE = ".exe" if os.name == "nt" else ""
PG_BIN = Path(os.getenv("PG_BIN") or Path(shutil.which("pg_ctl") or "pg_ctl").parent)
PG, REDIS, API, MOCK = (int(os.getenv(k, d)) for k, d in (
    ("LOCAL_PG_PORT", "55432"), ("LOCAL_REDIS_PORT", "56379"), ("LOCAL_API_PORT", "58000"), ("LOCAL_MOCK_PORT", "58001")))
OWNER, OWNER_PWD, DB = "imperion", "imperion_secret", "imperion_leads"
ENV = os.environ | {
    "DATABASE_URL": f"postgresql+asyncpg://imperion_app:imperion_app_secret@127.0.0.1:{PG}/{DB}",
    "MIGRATION_DATABASE_URL": f"postgresql+asyncpg://{OWNER}:{OWNER_PWD}@127.0.0.1:{PG}/{DB}",
    "APP_DB_PASSWORD": "imperion_app_secret",
    "REDIS_URL": f"redis://127.0.0.1:{REDIS}/0",
    "MOCK_LLM_URL": f"http://127.0.0.1:{MOCK}/mock-llm/qualify",
    "MOCK_CRM_URL": f"http://127.0.0.1:{MOCK}/mock-crm/leads",
    "TEST_API_URL": f"http://127.0.0.1:{API}",
    "PGPASSWORD": OWNER_PWD, "PYTHONUNBUFFERED": "1",
}


def is_open(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def wait(port: int, name: str) -> None:
    for _ in range(120):
        if is_open(port):
            return
        time.sleep(0.5)
    sys.exit(f"{name} did not open port {port}; see {LOGS}")


def run(*cmd: str) -> None:
    subprocess.run(cmd, cwd=ROOT, env=ENV, check=True)


def pg(tool: str) -> str:
    path = PG_BIN / f"{tool}{EXE}"
    if not path.exists():
        sys.exit(f"{path} not found: install PostgreSQL 15+ and set PG_BIN to its bin folder")
    return str(path)


def start_postgres() -> None:
    data = LOCAL / "pgdata"
    if not data.exists():
        pw = LOCAL / "pw.tmp"
        pw.write_text(OWNER_PWD)
        try:
            run(pg("initdb"), "-D", str(data), "-U", OWNER, f"--pwfile={pw}", "-A", "scram-sha-256",
                "-E", "UTF8", "--locale=C")
        finally:
            pw.unlink()
    if not is_open(PG):
        run(pg("pg_ctl"), "-D", str(data), "-l", str(LOGS / "postgres.log"), "-w",
            "-o", f"-p {PG} -c listen_addresses=127.0.0.1", "start")
    exists = subprocess.run([pg("psql"), "-h", "127.0.0.1", "-p", str(PG), "-U", OWNER, "-d", "postgres",
                             "-tAc", f"SELECT 1 FROM pg_database WHERE datname='{DB}'"],
                            env=ENV, capture_output=True, text=True, check=True).stdout.strip()
    if exists != "1":
        run(pg("createdb"), "-h", "127.0.0.1", "-p", str(PG), "-U", OWNER, DB)


def main() -> int:
    test = "--test" in sys.argv
    pytest_args = sys.argv[sys.argv.index("--") + 1:] if "--" in sys.argv else ["-v"]
    LOGS.mkdir(parents=True, exist_ok=True)
    procs: list[subprocess.Popen] = []

    def spawn(name: str, *cmd: str, cwd: Path = ROOT, **extra: str) -> None:
        out = open(LOGS / f"{name}.log", "ab")
        procs.append(subprocess.Popen(cmd, cwd=cwd, env=ENV | extra, stdout=out, stderr=subprocess.STDOUT))

    try:
        start_postgres()
        if not is_open(REDIS):
            spawn("redis", PY, str(ROOT / "scripts" / "fake_redis_server.py"), str(REDIS))
            wait(REDIS, "redis")
        run(PY, "-m", "alembic", "upgrade", "head")  # the only schema path; no create_all()
        run(PY, "-m", "app.seed")
        spawn("mock_services", PY, "-m", "uvicorn", "main:app", "--port", str(MOCK), cwd=ROOT / "mock_services")
        spawn("api", PY, "-m", "uvicorn", "app.main:app", "--port", str(API))
        # prefork is unsupported on Windows; threads keeps acks_late + concurrency.
        pool = ["--pool=threads"] if os.name == "nt" else []
        spawn("worker", PY, "-m", "celery", "-A", "app.tasks", "worker", "--loglevel=INFO", "--concurrency=4", *pool,
              DB_NULLPOOL="true")  # each task runs its own event loop: never reuse asyncpg connections
        spawn("beat", PY, "-m", "celery", "-A", "app.tasks", "beat", "--loglevel=INFO",
              "-s", str(LOCAL / "celerybeat-schedule"), DB_NULLPOOL="true")
        wait(MOCK, "mock_services")
        wait(API, "api")
        print(f"Stack up. API http://127.0.0.1:{API}  readiness /health/ready  logs {LOGS}", flush=True)
        if test:
            return subprocess.run([PY, "-m", "pytest", *pytest_args], cwd=ROOT, env=ENV).returncode
        while all(p.poll() is None for p in procs):
            time.sleep(2)
        return 1
    except KeyboardInterrupt:
        return 0
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                p.kill()
        if (LOCAL / "pgdata").exists():
            subprocess.run([pg("pg_ctl"), "-D", str(LOCAL / "pgdata"), "-m", "fast", "stop"],
                           env=ENV, capture_output=True)


if __name__ == "__main__":
    sys.exit(main())
