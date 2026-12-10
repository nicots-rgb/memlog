"""Zero-dependency stdio MCP server for memlog (strictly read-only)."""

from __future__ import annotations

import json
import os
import sys
import threading
from pathlib import Path
from typing import Any

from memlog import __version__
from memlog.schema import (
    day_snapshot,
    get_thread_context,
    life_stats,
    on_this_day,
    open_db,
    person_summary,
    search_life,
)

INSTRUCTIONS = (
    "Local-first read-only personal life timeline index (SQLite FTS5). "
    "Use life_stats to see indexed date spans and sources; "
    "day_snapshot for 'what did I do on date X'; "
    "on_this_day for comparing a calendar date across years; "
    "person_summary to find a person's chat history and fuzzy-match their display name; "
    "search_life for full-text search (supports English, Spanish, and Chinese); "
    "and get_thread_context to read surrounding messages around a hit."
)


def default_db_path() -> Path:
    env_db = os.environ.get("MEMLOG_DB")
    if env_db:
        return Path(env_db).expanduser().resolve()
    env_vault = os.environ.get("MEMLOG_VAULT")
    if env_vault:
        return (Path(env_vault).expanduser() / "life.sqlite").resolve()
    return (Path.home() / "life-archive" / "life.sqlite").resolve()


def tool_specs() -> list[dict[str, Any]]:
    return [
        {
            "name": "day_snapshot",
            "description": (
                "Reconstruct what happened around a specific date (YYYY-MM-DD). Returns location pins/anchors, "
                "most active 1-on-1 chats, active group chat counts, and a chronological timeline of 1-on-1 and self messages. "
                "Use this first for questions like 'what did I do on New Year's Eve 2025?'."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "date": {"type": "string", "description": "Center date in YYYY-MM-DD format."},
                    "window_days": {
                        "type": "integer",
                        "description": "Days before and after center date to include (default 0 = exact date; set 1 for +/- 1 day context, max 7).",
                    },
                    "include_groups": {
                        "type": "boolean",
                        "description": "Include all other people's group-chat chatter (default false; your own group messages and location pins are always included).",
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Max timeline entries to return (default 160, max 300).",
                    },
                    "time_from": {
                        "type": "string",
                        "description": "Optional start time filter in HH:MM (e.g. '12:00' to read afternoon/evening if a busy day truncated).",
                    },
                    "time_to": {
                        "type": "string",
                        "description": "Optional end time filter in HH:MM (e.g. '23:59').",
                    },
                },
                "required": ["date"],
            },
        },
        {
            "name": "search_life",
            "description": (
                "BM25 full-text search across messages, locations, links, and notes (supports English, Spanish, and Chinese). "
                "Returns ranked hits with event_id so you can call get_thread_context for full conversation context."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Search words or quoted phrases (e.g. 'birthday', '\"happy birthday\"', '生日', 'cumple')."},
                    "person": {"type": "string", "description": "Optional fuzzy filter on chat/person name."},
                    "source": {"type": "string", "description": "Optional source filter (e.g. 'wechat', 'photo')."},
                    "date_from": {"type": "string", "description": "Optional inclusive start date YYYY-MM-DD."},
                    "date_to": {"type": "string", "description": "Optional inclusive end date YYYY-MM-DD."},
                    "self_only": {"type": "boolean", "description": "Only return events sent/authored by the user (default false)."},
                    "limit": {"type": "integer", "description": "Max results (default 15, max 50)."},
                },
                "required": ["query"],
            },
        },
        {
            "name": "get_thread_context",
            "description": "Read messages immediately before and after a specific event_id in the same conversation thread.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "event_id": {"type": "integer", "description": "Numeric event_id returned by search_life, day_snapshot, person_summary, or on_this_day."},
                    "before": {"type": "integer", "description": "Messages before anchor (default 12, max 40)."},
                    "after": {"type": "integer", "description": "Messages after anchor (default 12, max 40)."},
                },
                "required": ["event_id"],
            },
        },
        {
            "name": "person_summary",
            "description": (
                "Fuzzy-match a person's name/remark/nickname across chats and return matched threads, "
                "first/last contact dates, activity by year, shared location pins, and recent messages."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "Partial or full name/nickname to look up."},
                    "limit": {"type": "integer", "description": "Number of recent messages to include (default 15, max 30)."},
                },
                "required": ["name"],
            },
        },
        {
            "name": "on_this_day",
            "description": "Compare a calendar date (MM-DD, e.g. '12-10') across every year in the archive.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "month_day": {"type": "string", "description": "Calendar month and day as MM-DD (e.g. '12-31')."},
                    "include_groups": {"type": "boolean", "description": "Include group chatter in highlights (default false)."},
                },
                "required": ["month_day"],
            },
        },
        {
            "name": "life_stats",
            "description": "Show indexed date range, sources, event counts by year, location count, and top 1-on-1 contacts.",
            "inputSchema": {"type": "object", "properties": {}},
        },
    ]


def dispatch_tool(db_path: Path, name: str, args: dict[str, Any]) -> dict[str, Any]:
    conn = open_db(db_path, readonly=True)
    try:
        if name == "day_snapshot":
            return day_snapshot(
                conn,
                date_str=str(args["date"]),
                window_days=int(args.get("window_days", 0)),
                include_groups=bool(args.get("include_groups", False)),
                limit=int(args.get("limit", 160)),
                time_from=args.get("time_from"),
                time_to=args.get("time_to"),
            )
        if name == "search_life":
            return search_life(
                conn,
                query=str(args.get("query", "")),
                person=args.get("person"),
                source=args.get("source"),
                date_from=args.get("date_from"),
                date_to=args.get("date_to"),
                self_only=bool(args.get("self_only", False)),
                limit=int(args.get("limit", 15)),
            )
        if name == "get_thread_context":
            return get_thread_context(
                conn,
                event_id=int(args["event_id"]),
                before=int(args.get("before", 12)),
                after=int(args.get("after", 12)),
            )
        if name == "person_summary":
            return person_summary(
                conn,
                name=str(args.get("name", "")),
                limit=int(args.get("limit", 15)),
            )
        if name == "on_this_day":
            return on_this_day(
                conn,
                month_day=str(args["month_day"]),
                include_groups=bool(args.get("include_groups", False)),
            )
        if name == "life_stats":
            return life_stats(conn)
        raise ValueError(f"Unknown tool: {name}")
    finally:
        conn.close()


def handle_jsonrpc_request(db_path: Path, req: dict[str, Any]) -> dict[str, Any] | None:
    """Process one JSON-RPC 2.0 request and return a response dict (or None for notifications)."""
    method = req.get("method")
    rid = req.get("id")
    params = req.get("params") or {}

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "protocolVersion": params.get("protocolVersion") or "2025-06-18",
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "memlog", "version": __version__},
                "instructions": INSTRUCTIONS,
            },
        }
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": rid, "result": {"tools": tool_specs()}}
    if method == "tools/call":
        name = params.get("name", "")
        arguments = params.get("arguments") or {}
        try:
            result = dispatch_tool(db_path, name, arguments if isinstance(arguments, dict) else {})
            content = json.dumps(result, ensure_ascii=False, indent=1)
            is_error = False
        except Exception as e:
            content = f"memlog error: {type(e).__name__}: {e}"
            is_error = True
        return {
            "jsonrpc": "2.0",
            "id": rid,
            "result": {"content": [{"type": "text", "text": content}], "isError": is_error},
        }
    if method == "ping":
        return {"jsonrpc": "2.0", "id": rid, "result": {}}
    if rid is not None and method:
        return {
            "jsonrpc": "2.0",
            "id": rid,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }
    return None


def serve_stdio(db_path: Path | None = None) -> None:
    target_db = (db_path or default_db_path()).resolve()
    lock = threading.Lock()
    out = sys.stdout.buffer

    def send(obj: dict[str, Any]) -> None:
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8") + b"\n"
        with lock:
            out.write(data)
            out.flush()

    for raw in sys.stdin.buffer:
        line = raw.strip()
        if not line:
            continue
        try:
            req = json.loads(line.decode("utf-8", errors="replace"))
        except ValueError:
            continue
        if not isinstance(req, dict):
            continue
        resp = handle_jsonrpc_request(target_db, req)
        if resp is not None:
            send(resp)
