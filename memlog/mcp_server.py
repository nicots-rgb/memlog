"""Zero-dependency stdio MCP server for memlog v1.0.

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
    encounters,
    fetch_detail,
    get_profiles,
    get_thread_context,
    life_stats,
    list_people,
    list_places,
    on_this_day,
    open_db,
    person_summary,
    resolve_person,
    save_profile,
    search_life,
    thread_timeline,
)

INSTRUCTIONS = (
    "Local-first personal life timeline index (SQLite FTS5) across multiple sources "
    "(wechat, photo, telegram, calendar, gmail, gdrive) plus a curated profiles/aliases layer. "
    "Raw events are read-only; only save_profile writes to curated profiles. "
    "SELECTIVE ACCESS WORKFLOW (decide which sources to hit per question instead of dumping everything): "
    "(1) For a specific date -> day_snapshot(date, sources=...) — returns capped per-source anchor buckets "
    "(calendar, photo, gmail, gdrive, location_pins) + 1-on-1 chats + paginated timeline (use offset/next_offset or time_from/time_to if truncated); "
    "(2) For a calendar date across years -> on_this_day; "
    "(3) For targeted search -> search_life returns hits_by_source across all sources so you can triage in one call and re-query with sources=[...], category=..., or with_context=true; "
    "(4) For lazy full reads -> fetch_detail(event_id) opens the untruncated text, expanded chat window, or live Gmail body / Drive doc text on demand; "
    "(5) For a person -> if ambiguous or a nickname/emoji display name, call resolve_person first; person_summary accepts `person` (checks saved_profile + aliases, cadence, opening+peak+recent, paired pin context, cross-chat mentions); "
    "(6) For 'when did I last see X?' -> call encounters(person) FIRST (one call combines paired location pins, arrival/RSVP cues, Calendar overlap, and co-dated photos); "
    "(7) BROAD-DISCOVERY PROTOCOL (for exhaustive/count questions like 'how many people did I date?', 'every trip', 'best friend'): "
    "NEVER answer from memory of an earlier top-15 list. For travel -> list_places(group_by='country') + list_places(group_by='trip') (auto-excludes home base & splits domestic trips by GPS). "
    "For people -> sweep list_people(min_active_days=3, min_self_ratio=0.25, max_self_ratio=0.75, limit=80) across total/burst/late_night sorts AND grouped search_life(..., text_only=True, group_by='thread', include_groups=False) "
    "across explicit + softer meeting/romantic cues, then run thread_timeline(person, mode='arc') on every ambiguous candidate before counting; "
    "(8) After resolving a person/alias or receiving a user correction -> save_profile (pass aliases=[...] + thread='...' to permanently link nicknames like 'Robert' -> 'RGV'; set user_verified=true ONLY when confirmed by the user; pass null for a fact key to delete it). "
    "(9) Check life_stats.sync_freshness.photo_sync_due occasionally: if true (>60 days since last phone photo sync), gently remind the user to plug in their phone when convenient."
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
                "Reconstruct what happened on/around a specific date (YYYY-MM-DD). Returns capped per-source anchor buckets "
                "(calendar, photo, gmail, gdrive, location_pins), events_by_source, active 1-on-1 chats, and paginated timeline."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "date": {"type": "string", "description": "Center date in YYYY-MM-DD format."},
                    "window_days": {"type": "integer", "description": "Days before and after center date (default 0 = exact date, max 7)."},
                    "sources": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional list of sources to include (e.g. ['wechat','photo','calendar','gmail','gdrive','telegram']). Omit for all.",
                    },
                    "include_groups": {"type": "boolean", "description": "Include other people's group-chat chatter (default false)."},
                    "offset": {"type": "integer", "description": "Pagination offset for single-day timelines (use next_offset when truncated)."},
                    "limit": {"type": "integer", "description": "Max timeline entries (default 160, max 300)."},
                    "time_from": {"type": "string", "description": "Optional start time filter in HH:MM (e.g. '12:00')."},
                    "time_to": {"type": "string", "description": "Optional end time filter in HH:MM (e.g. '23:59')."},
                },
                "required": ["date"],
            },
        },
        {
            "name": "search_life",
            "description": (
                "CJK-aware BM25 full-text search across all indexed sources. Always returns hits_by_source so you can triage "
                "which sources matter and re-query with sources=[...], category, or with_context=true (±2 surrounding chat turns)."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Search words, OR expressions, or quoted phrases."},
                    "person": {"type": "string", "description": "Optional fuzzy person/alias filter."},
                    "exclude_person": {"type": "string", "description": "Optional thread name to EXCLUDE (e.g. search 'Jordan' with exclude_person='Jordan' for cross-chat mentions)."},
                    "source": {"type": "string", "description": "Optional single source filter (e.g. 'wechat', 'photo', 'gmail', 'calendar', 'gdrive', 'telegram')."},
                    "sources": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional list of sources to search (e.g. ['gmail','calendar']).",
                    },
                    "category": {"type": "string", "description": "Optional index-time category filter (e.g. 'personal', 'travel', 'receipt', 'promo')."},
                    "exclude_categories": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional categories to exclude (e.g. ['promo']).",
                    },
                    "date_from": {"type": "string", "description": "Optional inclusive start date YYYY-MM-DD."},
                    "date_to": {"type": "string", "description": "Optional inclusive end date YYYY-MM-DD."},
                    "self_only": {"type": "boolean", "description": "Only return events authored by the user (default false)."},
                    "text_only": {"type": "boolean", "description": "Search message text & location names only, ignoring thread_name/sender_name (default false)."},
                    "with_context": {"type": "boolean", "description": "Attach ±2 adjacent chat messages directly to each hit (default false)."},
                    "group_by": {"type": "string", "enum": ["thread"], "description": "Set to 'thread' to aggregate hit counts + samples per contact."},
                    "include_groups": {"type": "boolean", "description": "Include group chats (default true; set false for 1-on-1 discovery)."},
                    "offset": {"type": "integer", "description": "Pagination offset (use next_offset when truncated)."},
                    "limit": {"type": "integer", "description": "Max results or grouped threads (default 15, max 50)."},
                },
                "required": ["query"],
            },
        },
        {
            "name": "fetch_detail",
            "description": (
                "Unified lazy detail reader for ANY event_id across all sources. Returns untruncated text + metadata, "
                "expands surrounding messages for wechat/telegram, and lazily fetches full Gmail email body or Drive document "
                "text on demand when source is gmail/gdrive."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "event_id": {"type": "integer", "description": "Numeric event_id from any memlog tool result."},
                    "context_window": {"type": "integer", "description": "Surrounding chat messages each side for wechat/telegram (default 6, max 30)."},
                },
                "required": ["event_id"],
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
            "name": "resolve_person",
            "description": (
                "Resolve a natural name or alias to ranked candidate threads (saved profile aliases -> exact -> word-boundary -> substring, "
                "1-on-1 before groups, volume-ordered). Flags `ambiguous: true` when a low-volume decoy might hide a nickname/emoji display name."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "person": {"type": "string", "description": "Natural name, nickname, or partial display name."},
                    "limit": {"type": "integer", "description": "Max candidate threads (default 10, max 30)."},
                },
                "required": ["person"],
            },
        },
        {
            "name": "person_summary",
            "description": (
                "Fast alias-aware person dossier (<10ms). Accepts `person` (or legacy `name`). Returns saved_profile, "
                "ambiguous flag + matched_threads candidates, behavioral stats, monthly cadence, opening + peak_month_sample + "
                "recent msgs, shared locations paired with adjacent message context, and cross-chat mentions."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "person": {"type": "string", "description": "Person name, alias, or partial display name."},
                    "name": {"type": "string", "description": "Legacy alias for `person`."},
                    "limit": {"type": "integer", "description": "Number of recent messages to include (default 10, max 25)."},
                },
            },
        },
        {
            "name": "encounters",
            "description": (
                "One-call answer to 'when did I last see X?' (newest first). Combines location pins paired with ±2 adjacent messages "
                "(so live meetups vs future invites are obvious), arrival/RSVP/接龙 cues, matching Calendar events, and co-dated photo GPS clusters."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "person": {"type": "string", "description": "Person name, alias, or thread display name."},
                    "date_from": {"type": "string", "description": "Optional inclusive start date YYYY-MM-DD."},
                    "date_to": {"type": "string", "description": "Optional inclusive end date YYYY-MM-DD."},
                    "limit": {"type": "integer", "description": "Max candidate encounter dates (default 25, max 60)."},
                },
                "required": ["person"],
            },
        },
        {
            "name": "thread_timeline",
            "description": (
                "Sample a person's entire conversation arc in ONE call (`mode='arc'`) or read sequentially (`mode='chronological'`) "
                "with date_from/date_to and resumable offset/next_offset pagination. All locations include adjacent message context."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "person": {"type": "string", "description": "Fuzzy person, alias, or chat name."},
                    "mode": {"type": "string", "enum": ["arc", "chronological"], "description": "Default 'arc'."},
                    "date_from": {"type": "string", "description": "Optional start date YYYY-MM-DD."},
                    "date_to": {"type": "string", "description": "Optional end date YYYY-MM-DD."},
                    "offset": {"type": "integer", "description": "Pagination offset in chronological mode (use next_offset when truncated)."},
                    "limit": {"type": "integer", "description": "Max messages across segments (default 60, max 180)."},
                },
                "required": ["person"],
            },
        },
        {
            "name": "list_people",
            "description": (
                "Macro discovery across all chat contacts (WeChat + Telegram) with behavioral metrics: first_date, last_date, "
                "active_days, years_active, msgs_per_active_day (burst), self_ratio, late_night_ratio, location_pins, peak_month, and saved_relation."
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
                    "min_messages": {"type": "integer", "description": "Minimum total messages (default 30)."},
                    "min_active_days": {"type": "integer", "description": "Minimum distinct active days (default 1; set >=3 to strip 1-day bursts)."},
                    "max_active_days": {"type": "integer", "description": "Optional max active days."},
                    "min_self_ratio": {"type": "number", "description": "Optional min self_ratio 0..1 (e.g. 0.25)."},
                    "max_self_ratio": {"type": "number", "description": "Optional max self_ratio 0..1 (e.g. 0.75)."},
                    "include_groups": {"type": "boolean", "description": "Include group chats (default false)."},
                    "limit": {"type": "integer", "description": "Max contacts to return (default 30, max 100)."},
                },
            },
        },
        {
            "name": "list_places",
            "description": (
                "Summarize travel history and geographic footprint from GPS-tagged photos & locations. "
                "group_by='trip' auto-detects & excludes home base (include_home=false default) and splits domestic trips by GPS distance."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Optional fuzzy filter on city, neighborhood, or country."},
                    "date_from": {"type": "string", "description": "Optional inclusive start date YYYY-MM-DD."},
                    "date_to": {"type": "string", "description": "Optional inclusive end date YYYY-MM-DD."},
                    "group_by": {"type": "string", "enum": ["trip", "country", "place"], "description": "Aggregation mode (default 'trip')."},
                    "source": {"type": "string", "description": "Source filter: 'photo' (default), 'wechat', or 'all'."},
                    "include_home": {"type": "boolean", "description": "In trip mode, include home-base days (default false)."},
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
            "description": (
                "Show indexed date range, per-source counts, yearly counts, location count, saved profiles, top 1-on-1 contacts, "
                "and sync_freshness (including photo_sync_age_days and 60-day photo_sync_due nudge)."
            ),
            "inputSchema": {"type": "object", "properties": {}},
        },
        {
            "name": "get_profiles",
            "description": "List or search saved curated dossiers, aliases, and user-verified corrections stored in memlog.",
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
                "Save or update a curated dossier, person aliases, or user correction in the separate `profiles` knowledge layer "
                "(previous versions archived automatically; raw events never modified). Pass `aliases` and `thread` to permanently "
                "map natural names to nickname/emoji threads. Set user_verified=true ONLY when explicitly confirmed by the user."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "key": {"type": "string", "description": "Stable key like 'person:jordan' or 'topic:travel-timeline'."},
                    "kind": {"type": "string", "enum": ["person", "milestone", "place", "topic"], "description": "Profile type."},
                    "title": {"type": "string", "description": "Display name (e.g. 'Jordan', '2024 Travel Timeline')."},
                    "relation": {"type": "string", "description": "Short tag like 'partner', 'dated', 'best-friend', 'cousin', 'friend', 'coworker'."},
                    "thread": {"type": "string", "description": "Optional exact chat thread name to bind this person profile to (for nickname/emoji handles)."},
                    "aliases": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional list of natural names/nicknames so resolve_person always finds this thread.",
                    },
                    "replace_aliases": {"type": "boolean", "description": "Replace existing aliases instead of merging (default false)."},
                    "summary": {"type": "string", "description": "Concise, evidence-backed summary or timeline."},
                    "facts": {"type": "object", "description": "Structured key-value facts (merges by key; pass null to delete a key)."},
                    "replace_facts": {"type": "boolean", "description": "Replace entire facts object instead of merging (default false)."},
                    "user_verified": {"type": "boolean", "description": "True ONLY if the user explicitly stated/confirmed these facts (default false)."},
                    "as_of_date": {"type": "string", "description": "Optional YYYY-MM-DD evidence cutoff (defaults to latest indexed date)."},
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
                aliases=args.get("aliases") if isinstance(args.get("aliases"), list) else None,
                replace_aliases=bool(args.get("replace_aliases", False)),
                thread=args.get("thread"),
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
                sources=args.get("sources") if isinstance(args.get("sources"), list) else None,
                offset=int(args.get("offset", 0)),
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
                sources=args.get("sources") if isinstance(args.get("sources"), list) else None,
                category=args.get("category"),
                exclude_categories=args.get("exclude_categories") if isinstance(args.get("exclude_categories"), list) else None,
                date_from=args.get("date_from"),
                date_to=args.get("date_to"),
                self_only=bool(args.get("self_only", False)),
                text_only=bool(args.get("text_only", False)),
                with_context=bool(args.get("with_context", False)),
                group_by=args.get("group_by"),
                include_groups=bool(args.get("include_groups", True)),
                offset=int(args.get("offset", 0)),
                limit=int(args.get("limit", 15)),
            )
        if name == "fetch_detail":
            return fetch_detail(
                conn,
                event_id=int(args["event_id"]),
                vault_dir=db_path.parent,
                context_window=max(0, min(int(args.get("context_window", 6)), 30)),
            )
        if name == "get_thread_context":
            return get_thread_context(
                conn,
                event_id=int(args["event_id"]),
                before=int(args.get("before", 12)),
                after=int(args.get("after", 12)),
            )
        if name == "resolve_person":
            return resolve_person(
                conn,
                person=str(args.get("person", "")),
                limit=int(args.get("limit", 10)),
            )
        if name == "person_summary":
            return person_summary(
                conn,
                name=str(args.get("name", "")),
                person=args.get("person"),
                limit=int(args.get("limit", 10)),
            )
        if name == "encounters":
            return encounters(
                conn,
                person=str(args.get("person", "")),
                date_from=args.get("date_from"),
                date_to=args.get("date_to"),
                limit=int(args.get("limit", 25)),
            )
        if name == "thread_timeline":
            return thread_timeline(
                conn,
                person=str(args.get("person", "")),
                mode=str(args.get("mode", "arc")),
                date_from=args.get("date_from"),
                date_to=args.get("date_to"),
                offset=int(args.get("offset", 0)),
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
