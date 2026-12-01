"""Command-line adapter; no web server or API key needed for the engine."""

import argparse
import json
from pathlib import Path
import sqlite3
import sys

from .contracts import LedgerError
from .demo import run_demo
from .query import build_report, compare_modes, explain_cell, replay_run
from .store import Ledger


def load_json(path):
    file = Path(path)
    if file.stat().st_size > 2 * 1024 * 1024:
        raise LedgerError("input_too_large", "Query JSON exceeds 2 MiB.")
    return json.loads(file.read_text(encoding="utf-8"))


def main(argv=None):
    parser = argparse.ArgumentParser(prog="knownthen", description="Reconstruct and explain data available at a past decision.")
    parser.add_argument("--db", default="data/knownthen.db", help="SQLite ledger path (default: data/knownthen.db)")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init", help="Initialize the database and show counts")
    demo = commands.add_parser("demo", help="Load synthetic data and compare both time modes")
    demo.add_argument("--output")
    ingest = commands.add_parser("ingest", help="Validate and ingest an immutable CSV batch")
    ingest.add_argument("file")
    ingest.add_argument("--source", required=True)
    ingest.add_argument("--policy", choices=["quarantine", "strict"], default="quarantine")
    for name in ["run", "compare"]:
        cmd = commands.add_parser(name)
        cmd.add_argument("requests", help="JSON array of requests")
        cmd.add_argument("specs", help="JSON array of feature specifications")
        cmd.add_argument("--output")
        if name == "run":
            cmd.add_argument("--mode", choices=["as_known", "event_time"], default="as_known")
    replay = commands.add_parser("replay", help="Verify the original frozen input manifest")
    replay.add_argument("run_id")
    explain = commands.add_parser("explain", help="Explain a feature cell against its original inputs")
    explain.add_argument("run_id")
    explain.add_argument("request_id")
    explain.add_argument("feature")
    serve = commands.add_parser("serve", help="Start the local dashboard and API")
    serve.add_argument("--port", type=int, default=8000)
    args = parser.parse_args(argv)
    try:
        if args.command == "serve":
            if not 1 <= args.port <= 65535:
                parser.error("port must be between 1 and 65535")
            import uvicorn
            from .api import create_app
            uvicorn.run(create_app(args.db), host="127.0.0.1", port=args.port)
            return 0
        ledger = Ledger(args.db)
        if args.command == "init":
            result = ledger.metadata()
        elif args.command == "demo":
            result = run_demo(ledger)
        elif args.command == "ingest":
            from .contracts import MAX_BYTES
            if Path(args.file).stat().st_size > MAX_BYTES:
                raise LedgerError("input_too_large", "CSV exceeds the documented byte limit.")
            result = ledger.ingest_csv(Path(args.file).read_bytes().decode("utf-8"), source=args.source, policy=args.policy)
        elif args.command in {"run", "compare"}:
            requests, specs = load_json(args.requests), load_json(args.specs)
            result = build_report(ledger, requests, specs, args.mode) if args.command == "run" else compare_modes(ledger, requests, specs)
        elif args.command == "replay":
            result = replay_run(ledger, args.run_id)
        else:
            result = explain_cell(ledger, args.run_id, args.request_id, args.feature)
        rendered = json.dumps(result, indent=2, sort_keys=True, allow_nan=False) + "\n"
        if getattr(args, "output", None):
            destination = Path(args.output).resolve()
            protected = [Path(args.db).resolve()]
            protected += [Path(getattr(args, name)).resolve() for name in ("requests", "specs") if hasattr(args, name)]
            if destination in protected or destination.exists():
                raise LedgerError("output_exists", "Choose a new output path; existing files are not overwritten.")
            destination.parent.mkdir(parents=True, exist_ok=True)
            with destination.open("x", encoding="utf-8") as stream:
                stream.write(rendered)
            print(json.dumps({"saved": str(destination), "run_id": result.get("run_id")}))
        else:
            print(rendered, end="")
        if args.command == "ingest" and result.get("status") == "blocked":
            return 3
        if args.command == "replay" and not result.get("matches"):
            return 4
        return 0
    except LedgerError as exc:
        print(json.dumps({"error": {"code": exc.code, "message": exc.message, "details": exc.details}}), file=sys.stderr)
        return 2
    except sqlite3.DatabaseError:
        print(json.dumps({"error": {"code": "database_unavailable", "message": "The database could not be opened or read. Check its format, permissions, and availability."}}), file=sys.stderr)
        return 2
    except (OSError, ValueError, UnicodeError) as exc:
        print(json.dumps({"error": {"code": "invalid_input", "message": str(exc)}}), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
