"""Zero-dependency stdio MCP server for memlog.

Raw events are strictly read-only. Only save_profile writes to the separate
curated `profiles` / `profile_revisions` knowledge layer inside life.sqlite.
"""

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
    get_profiles,
    get_thread_context,
    life_stats,
    list_people,
    list_places,
    on_this_day,
    open_db,
    person_summary,
    save_profile,
    search_life,
    thread_timeline,
)

INSTRUCTIONS = (
    "Local-first personal life timeline index (SQLite FTS5) plus a curated profiles/dossiers layer. "
    "Raw events are read-only; only save_profile writes to curated profiles. "
    "Workflow tips: "
    "(1) For a specific date -> day_snapshot (use time_from/time_to if a busy day truncates); "
    "(2) For a calendar date across years -> on_this_day; "
    "(3) For a specific person -> person_summary (checks saved_profile, monthly cadence, opening+peak+recent msgs, and cross-chat mentions), "
    "then thread_timeline(person, mode='arc') to read the full relationship arc in one call; "
    "(4) BROAD-DISCOVERY PROTOCOL (CRITICAL for exhaustive/count questions like 'how many people did I date?', 'every trip I took', 'who is my best friend?'): "
    "NEVER answer from memory of an earlier top-15 list. Always run a systematic sweep first: "
    "(a) for travel/location history -> call list_places(group_by='country') and list_places(group_by='trip') (auto-excludes home base and splits domestic trips by GPS distance); "
    "(b) for people discovery -> call list_people with date windows + min_active_days=3 + min_self_ratio=0.25 + max_self_ratio=0.75 + limit=80 (across total, burst, and late_night sorts — this filters out 1-day spam/delivery bursts), "
    "(c) run search_life(..., text_only=True, group_by='thread', include_groups=False, limit=40) across BOTH explicit keywords (apps/labels like 'tinder OR bumble OR hinge OR 约会 OR cita') AND softer romantic/meeting signals ('\"miss u\" OR kiss OR \"last night\" OR \"come over\" OR hotel OR 想你 OR 宝贝'), "
    "(d) inspect EVERY serious candidate with person_summary (which includes peak_month_sample) AND call thread_timeline(person, mode='arc') on every ambiguous/coin-flip candidate before counting; "
    "(5) After completing a deep portrait or receiving a user correction -> save_profile (set user_verified=true ONLY when the user explicitly stated/confirmed a fact; pass null for a fact key to delete it, or replace_facts=true)."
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
                "Reconstruct what happened on/around a specific date (YYYY-MM-DD). Returns location pins/anchors, "
                "most active 1-on-1 chats, group chat counts, and chronological 1-on-1/self messages."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "date": {"type": "string", "description": "Center date in YYYY-MM-DD format."},
                    "window_days": {
                        "type": "integer",
                        "description": "Days before and after center date to include (default 0 = exact date; set 1 for +/-1 day, max 7).",
                    },
                    "include_groups": {
                        "type": "boolean",
                        "description": "Include other people's group-chat chatter (default false).",
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Max timeline entries to return (default 160, max 300).",
                    },
                    "time_from": {
                        "type": "string",
                        "description": "Optional start time filter in HH:MM (e.g. '12:00').",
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
                "BM25 full-text search across messages, locations, links, and notes (English, Spanish, Chinese). "
                "Set text_only=true to search message bodies without thread_name hijacking results; "
                "use exclude_person to find what was said ABOUT someone in OTHER chats; "
                "use group_by='thread' to rank matching threads across the whole archive."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Search words, OR expressions, or quoted phrases (e.g. 'birthday', '生日', 'miss u OR kiss OR date')."},
                    "person": {"type": "string", "description": "Optional fuzzy filter on chat/person name."},
                    "exclude_person": {"type": "string", "description": "Optional fuzzy filter to EXCLUDE a thread name (e.g. search 'Jordan' with exclude_person='Jordan' to see friend mentions)."},
                    "source": {"type": "string", "description": "Optional source filter (e.g. 'wechat', 'photo')."},
                    "date_from": {"type": "string", "description": "Optional inclusive start date YYYY-MM-DD."},
                    "date_to": {"type": "string", "description": "Optional inclusive end date YYYY-MM-DD."},
                    "self_only": {"type": "boolean", "description": "Only return events sent/authored by the user (default false)."},
                    "text_only": {"type": "boolean", "description": "Search message text & location names only, ignoring thread_name/sender_name (default false)."},
                    "group_by": {"type": "string", "enum": ["thread"], "description": "Set to 'thread' to aggregate hit counts + sample snippets per contact instead of raw message list."},
                    "include_groups": {"type": "boolean", "description": "Include group chats (default true; set false for 1-on-1 discovery)."},
                    "limit": {"type": "integer", "description": "Max results or grouped threads (default 15, max 50)."},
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
                    "event_id": {"type": "integer", "description": "Numeric event_id from another tool result."},
                    "before": {"type": "integer", "description": "Messages before anchor (default 12, max 40)."},
                    "after": {"type": "integer", "description": "Messages after anchor (default 12, max 40)."},
                },
                "required": ["event_id"],
            },
        },
        {
            "name": "person_summary",
            "description": (
                "Fast fuzzy person lookup (<5ms). Returns saved_profile (if previously profiled or corrected), "
                "behavioral stats, monthly cadence, opening AND recent messages, shared location pins, "
                "and mentions of this person in OTHER chats."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "Partial or full name/nickname to look up."},
                    "limit": {"type": "integer", "description": "Number of recent messages to include (default 10, max 25)."},
                },
                "required": ["name"],
            },
        },
        {
            "name": "thread_timeline",
            "description": (
                "Sample a person's entire conversation arc in ONE call without guessing event_ids. "
                "mode='arc' pulls balanced multi-turn windows across opening, early, mid, late, and closing phases plus all locations. "
                "mode='chronological' reads sequentially over an optional date_from..date_to range."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "person": {"type": "string", "description": "Fuzzy person or chat name."},
                    "mode": {"type": "string", "enum": ["arc", "chronological"], "description": "Default 'arc'."},
                    "date_from": {"type": "string", "description": "Optional start date YYYY-MM-DD."},
                    "date_to": {"type": "string", "description": "Optional end date YYYY-MM-DD."},
                    "limit": {"type": "integer", "description": "Max total messages across segments (default 60, max 180)."},
                },
                "required": ["person"],
            },
        },
        {
            "name": "list_people",
            "description": (
                "Macro discovery across all contacts with behavioral metrics: first_date, last_date, active_days, "
                "years_active, msgs_per_active_day (burst intensity), self_ratio, late_night_ratio (23:00-03:00), "
                "location_pins, peak_month, and any saved_relation tag. Ideal for 'who have I dated?' or 'who is my best friend?'."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sort_by": {
                        "type": "string",
                        "enum": ["total", "burst", "late_night", "longevity", "recent", "first_contact"],
                        "description": "Ranking metric (default 'total').",
                    },
                    "date_from": {"type": "string", "description": "Optional inclusive start date YYYY-MM-DD."},
                    "date_to": {"type": "string", "description": "Optional inclusive end date YYYY-MM-DD."},
                    "min_messages": {"type": "integer", "description": "Minimum total messages threshold (default 30)."},
                    "min_active_days": {"type": "integer", "description": "Minimum distinct active days (default 1; set >=3 to filter out 1-day delivery/event bursts)."},
                    "max_active_days": {"type": "integer", "description": "Optional max active days (useful for isolating short/medium chapters like 3-90 days)."},
                    "min_self_ratio": {"type": "number", "description": "Optional minimum self_ratio 0..1 (e.g. 0.25 filters out one-way notifications/broadcasts)."},
                    "max_self_ratio": {"type": "number", "description": "Optional maximum self_ratio 0..1 (e.g. 0.75 filters out self-notes/one-sided threads)."},
                    "include_groups": {"type": "boolean", "description": "Include group chats (default false)."},
                    "limit": {"type": "integer", "description": "Max contacts to return (default 30, max 100)."},
                },
            },
        },
        {
            "name": "list_places",
            "description": (
                "Summarize travel history and geographic footprint from GPS-tagged photos & locations. "
                "Use group_by='country' for all countries visited, group_by='trip' for chronological trips "
                "(auto-detects & excludes home base by default and splits domestic trips by GPS distance), "
                "or group_by='place' for top cities/neighborhoods."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Optional fuzzy filter on city, neighborhood, or country (e.g. 'Japan', 'Kyoto', 'Dubai')."},
                    "date_from": {"type": "string", "description": "Optional inclusive start date YYYY-MM-DD."},
                    "date_to": {"type": "string", "description": "Optional inclusive end date YYYY-MM-DD."},
                    "group_by": {
                        "type": "string",
                        "enum": ["trip", "country", "place"],
                        "description": "Aggregation mode (default 'trip').",
                    },
                    "source": {"type": "string", "description": "Source filter: 'photo' (default), 'wechat', or 'all'."},
                    "include_home": {"type": "boolean", "description": "In trip mode, include home-base days (default false = trips away from home only)."},
                    "limit": {"type": "integer", "description": "Max entries to return (default 100, max 300)."},
                },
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
            "description": "Show indexed date range, sources, yearly counts, location count, saved profile count, and top 1-on-1 contacts.",
            "inputSchema": {"type": "object", "properties": {}},
        },
        {
            "name": "get_profiles",
            "description": "List or search saved curated dossiers, relationship summaries, and user-verified corrections stored in memlog.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Optional keyword/name filter."},
                    "kind": {"type": "string", "enum": ["person", "milestone", "place", "topic"], "description": "Optional profile kind filter."},
                    "limit": {"type": "integer", "description": "Max profiles (default 25, max 100)."},
                },
            },
        },
        {
            "name": "save_profile",
            "description": (
                "Save or update a curated dossier or user correction in the separate `profiles` knowledge layer "
                "(previous versions are archived automatically; raw events are never modified). "
                "Set user_verified=true ONLY when the user explicitly confirmed or corrected the facts."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "key": {"type": "string", "description": "Stable key like 'person:jordan' or 'topic:travel-timeline'."},
                    "kind": {"type": "string", "enum": ["person", "milestone", "place", "topic"], "description": "Profile type."},
                    "title": {"type": "string", "description": "Display name (e.g. 'Jordan', '2024 Travel Timeline')."},
                    "relation": {"type": "string", "description": "Short tag like 'partner', 'dated', 'best-friend', 'cousin', 'friend', 'coworker'."},
                    "summary": {"type": "string", "description": "Concise, evidence-backed summary or timeline."},
                    "facts": {"type": "object", "description": "Structured key-value facts (merges into existing facts; pass null for a key to delete it)."},
                    "replace_facts": {"type": "boolean", "description": "If true, replace the entire facts object instead of merging (default false)."},
                    "user_verified": {"type": "boolean", "description": "True ONLY if the user explicitly stated/confirmed these facts (default false = AI-inferred)."},
                    "as_of_date": {"type": "string", "description": "Optional YYYY-MM-DD evidence cutoff (defaults to latest indexed event date)."},
                },
                "required": ["key", "kind", "title", "summary"],
            },
        },
    ]


def dispatch_tool(db_path: Path, name: str, args: dict[str, Any]) -> dict[str, Any]:
    if name == "save_profile":
        conn = open_db(db_path, readonly=False)
        try:
            return save_profile(
                conn,
                key=str(args.get("key", "")),
                kind=str(args.get("kind", "person")),
                title=str(args.get("title", "")),
                summary=str(args.get("summary", "")),
                relation=str(args.get("relation", "")),
                facts=args.get("facts") if isinstance(args.get("facts"), dict) else None,
                user_verified=bool(args.get("user_verified", False)),
                replace_facts=bool(args.get("replace_facts", False)),
                as_of_date=args.get("as_of_date"),
            )
        finally:
            conn.close()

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
                exclude_person=args.get("exclude_person"),
                source=args.get("source"),
                date_from=args.get("date_from"),
                date_to=args.get("date_to"),
                self_only=bool(args.get("self_only", False)),
                text_only=bool(args.get("text_only", False)),
                group_by=args.get("group_by"),
                include_groups=bool(args.get("include_groups", True)),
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
                limit=int(args.get("limit", 10)),
            )
        if name == "thread_timeline":
            return thread_timeline(
                conn,
                person=str(args.get("person", "")),
                mode=str(args.get("mode", "arc")),
                date_from=args.get("date_from"),
                date_to=args.get("date_to"),
                limit=int(args.get("limit", 60)),
            )
        if name == "list_people":
            return list_people(
                conn,
                sort_by=str(args.get("sort_by", "total")),
                date_from=args.get("date_from"),
                date_to=args.get("date_to"),
                min_messages=int(args.get("min_messages", 30)),
                min_active_days=int(args.get("min_active_days", 1)),
                max_active_days=int(args["max_active_days"]) if args.get("max_active_days") is not None else None,
                min_self_ratio=float(args["min_self_ratio"]) if args.get("min_self_ratio") is not None else None,
                max_self_ratio=float(args["max_self_ratio"]) if args.get("max_self_ratio") is not None else None,
                include_groups=bool(args.get("include_groups", False)),
                limit=int(args.get("limit", 30)),
            )
        if name == "list_places":
            return list_places(
                conn,
                query=args.get("query"),
                date_from=args.get("date_from"),
                date_to=args.get("date_to"),
                group_by=str(args.get("group_by", "trip")),
                source=args.get("source", "photo"),
                include_home=bool(args.get("include_home", False)),
                limit=int(args.get("limit", 100)),
            )
        if name == "on_this_day":
            return on_this_day(
                conn,
                month_day=str(args["month_day"]),
                include_groups=bool(args.get("include_groups", False)),
            )
        if name == "life_stats":
            return life_stats(conn)
        if name == "get_profiles":
            return get_profiles(
                conn,
                query=args.get("query"),
                kind=args.get("kind"),
                limit=int(args.get("limit", 25)),
            )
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
