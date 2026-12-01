"""Local-first HTTP adapter. Domain logic remains in store/query modules."""

from contextlib import asynccontextmanager
import csv
import io
import json
import os
from pathlib import Path
import sqlite3
from typing import Literal

from fastapi import FastAPI, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

from . import __version__
from .contracts import LedgerError, MAX_BYTES
from .demo import make_demo, run_demo
from .query import build_report, compare_modes, explain_cell, replay_run
from .store import Ledger


class BodyLimitMiddleware:
    """Bound request bytes even for chunked bodies and false Content-Length."""

    def __init__(self, app, limit=MAX_BYTES):
        self.app, self.limit = app, limit

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["method"] not in {"POST", "PUT", "PATCH"}:
            return await self.app(scope, receive, send)
        chunks, total = [], 0
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            chunk = message.get("body", b"")
            total += len(chunk)
            if total > self.limit:
                response = JSONResponse({"error": {"code": "body_too_large", "message": f"Request exceeds {self.limit} bytes."}}, status_code=413)
                return await response(scope, receive, send)
            chunks.append(chunk)
            if not message.get("more_body", False):
                break
        delivered = False

        async def replay_receive():
            nonlocal delivered
            if not delivered:
                delivered = True
                return {"type": "http.request", "body": b"".join(chunks), "more_body": False}
            return await receive()

        return await self.app(scope, replay_receive, send)


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class IngestBody(StrictModel):
    source: str = Field(default="upload", min_length=1, max_length=64)
    csv: str = Field(max_length=MAX_BYTES)
    policy: Literal["quarantine", "strict"] = "quarantine"


class RunBody(StrictModel):
    requests: list[dict] = Field(min_length=1, max_length=500)
    specs: list[dict] = Field(min_length=1, max_length=12)
    mode: Literal["as_known", "event_time"] = "as_known"


class CompareBody(StrictModel):
    requests: list[dict] = Field(min_length=1, max_length=500)
    specs: list[dict] = Field(min_length=1, max_length=12)


def create_app(db_path=None):
    path = Path(db_path or os.environ.get("KNOWNTHEN_DB", "data/knownthen.db"))

    @asynccontextmanager
    async def lifespan(app):
        app.state.ledger = Ledger(path)
        yield

    app = FastAPI(title="KnownThen", version=__version__, lifespan=lifespan, docs_url=None, redoc_url=None)
    app.add_middleware(BodyLimitMiddleware)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost", "[::1]", "testserver"])

    @app.middleware("http")
    async def response_headers(request, call_next):
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Content-Security-Policy"] = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
        if request.url.path.startswith("/api/"):
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.exception_handler(LedgerError)
    async def ledger_error(request, exc):
        return JSONResponse({"error": {"code": exc.code, "message": exc.message, "details": exc.details}}, status_code=exc.status)

    @app.exception_handler(sqlite3.OperationalError)
    async def database_error(request, exc):
        return JSONResponse({"error": {"code": "database_unavailable", "message": "The local database is busy or unavailable; try again."}}, status_code=503)

    def ledger(request):
        return request.app.state.ledger

    @app.get("/api/health")
    def health(request: Request):
        database = ledger(request)
        return {"status": "ok", "version": __version__, "storage": "SQLite", "local_only": True, **database.metadata(), "published_batches": len(database.current_batch_ids())}

    @app.get("/api/demo/spec")
    def demo_spec():
        return make_demo()

    @app.post("/api/demo")
    def demo(request: Request):
        return run_demo(ledger(request))

    @app.post("/api/ingest")
    def ingest(body: IngestBody, request: Request):
        return ledger(request).ingest_csv(body.csv, source=body.source, policy=body.policy)

    @app.get("/api/batches")
    def batches(request: Request, limit: int = Query(50, ge=1, le=100)):
        return {"items": ledger(request).batches(limit=limit)}

    @app.get("/api/batches/{batch_id}/quarantine")
    def quarantine(batch_id: str, request: Request, limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0)):
        return ledger(request).quarantine(batch_id, limit=limit, offset=offset)

    @app.post("/api/runs")
    def run(body: RunBody, request: Request):
        return build_report(ledger(request), body.requests, body.specs, mode=body.mode)

    @app.post("/api/compare")
    def compare(body: CompareBody, request: Request):
        return compare_modes(ledger(request), body.requests, body.specs)

    @app.get("/api/runs")
    def runs(request: Request, limit: int = Query(50, ge=1, le=100)):
        return {"items": ledger(request).list_runs(limit=limit)}

    @app.get("/api/runs/{run_id}")
    def get_run(run_id: str, request: Request):
        return ledger(request).get_run(run_id)

    @app.post("/api/runs/{run_id}/replay")
    def replay(run_id: str, request: Request):
        return replay_run(ledger(request), run_id)

    @app.get("/api/runs/{run_id}/explain")
    def explain(run_id: str, request: Request, request_id: str, feature: str,
                offset: int = Query(0, ge=0), limit: int = Query(200, ge=0, le=200)):
        return explain_cell(ledger(request), run_id, request_id, feature, offset=offset, limit=limit)

    @app.get("/api/runs/{run_id}/export.json")
    def export_json(run_id: str, request: Request):
        report = ledger(request).get_run(run_id)
        return Response(json.dumps(report, sort_keys=True, indent=2, allow_nan=False), media_type="application/json", headers={"Content-Disposition": f'attachment; filename="knownthen-{report["run_id"]}.json"'})

    @app.get("/api/runs/{run_id}/export.csv")
    def export_csv(run_id: str, request: Request):
        report = ledger(request).get_run(run_id)
        names = [s["name"] for s in report["manifest"]["feature_specs"]]
        output = io.StringIO(newline="")
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow(["request_id", "entity_id", "decision_at", *names])
        for row in report["rows"]:
            writer.writerow([row["request_id"], row["entity_id"], row["decision_at"], *(row["values"][n] for n in names)])
        return Response(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": f'attachment; filename="knownthen-{report["run_id"]}.csv"'})

    static = Path(__file__).with_name("static")
    app.mount("/static", StaticFiles(directory=static), name="static")

    @app.get("/", include_in_schema=False)
    def index():
        return FileResponse(static / "index.html")

    return app


app = create_app()
