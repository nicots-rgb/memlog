"""Command-line interface for memlog."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import time
from datetime import datetime
from pathlib import Path

from memlog import __version__
from memlog.mcp_server import default_db_path, serve_stdio
from memlog.schema import (
    day_snapshot,
    export_profiles_markdown,
    get_profiles,
    get_thread_context,
    life_stats,
    list_people,
    list_places,
    on_this_day,
    open_db,
    person_summary,
    rebuild_threads_table,
    search_life,
    thread_timeline,
)


def _default_vault() -> Path:
    env_v = os.environ.get("MEMLOG_VAULT")
    if env_v:
        return Path(env_v).expanduser().resolve()
    return (Path.home() / "life-archive").resolve()


def _resolve_db(args: argparse.Namespace) -> Path:
    if getattr(args, "db", None):
        return Path(args.db).expanduser().resolve()
    if getattr(args, "vault", None):
        return (Path(args.vault).expanduser() / "life.sqlite").resolve()
    return default_db_path()


def _install_hermes(vault_dir: Path, config_path: Path | None = None) -> dict:
    if config_path is None:
        local_app = os.environ.get("LOCALAPPDATA")
        if local_app and (Path(local_app) / "hermes" / "config.yaml").exists():
            config_path = Path(local_app) / "hermes" / "config.yaml"
        else:
            config_path = Path.home() / ".hermes" / "config.yaml"

    if not config_path.exists():
        raise FileNotFoundError(f"Hermes config.yaml not found at {config_path}")

    repo_entry = Path(__file__).resolve().parent.parent / "memlog.py"
    db_path = (vault_dir / "life.sqlite").resolve()
    py_exe = Path(sys.executable).resolve()

    raw = config_path.read_text(encoding="utf-8")
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    backup = config_path.with_name(f"{config_path.name}.bak-memlog-{ts}")
    shutil.copy2(config_path, backup)

    py_esc = str(py_exe).replace("\\", "\\\\")
    entry_esc = str(repo_entry).replace("\\", "\\\\")
    db_esc = str(db_path).replace("\\", "\\\\")
    block = (
        f"  memlog:\n"
        f"    command: \"{py_esc}\"\n"
        f"    args: [\"{entry_esc}\", \"mcp\", \"--db\", \"{db_esc}\"]\n"
    )

    if re.search(r"(?m)^  memlog:\s*$", raw):
        updated = re.sub(r"(?ms)^  memlog:\n(?:    [^\n]*\n)+", lambda _m: block, raw, count=1)
        action = "updated"
    elif re.search(r"(?m)^mcp_servers:\s*$", raw):
        updated = re.sub(r"(?m)^mcp_servers:\s*\n", lambda _m: f"mcp_servers:\n{block}", raw, count=1)
        action = "inserted"
    else:
        updated = raw.rstrip() + f"\n\nmcp_servers:\n{block}"
        action = "appended"

    config_path.write_text(updated, encoding="utf-8", newline="\n")
    return {
        "action": action,
        "config": str(config_path),
        "backup": str(backup),
        "db": str(db_path),
        "python": str(py_exe),
        "entrypoint": str(repo_entry),
    }


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="memlog", description="Local-first personal life timeline index and MCP server.")
    p.add_argument("--version", action="version", version=f"memlog {__version__}")
    sub = p.add_subparsers(dest="cmd", required=True)

    # sync
    p_sync = sub.add_parser("sync", help="Ingest or incrementally update a local source into the vault.")
    sync_sub = p_sync.add_subparsers(dest="source", required=True)

    p_wx = sync_sub.add_parser("wechat", help="Sync local Windows WeChat 4.x chat history (read-only).")
    p_wx.add_argument("--vault", type=Path, default=_default_vault(), help="Private vault directory (outside git).")
    p_wx.add_argument("--wx-dir", type=Path, default=None, help="Optional path to xwechat_files/<account> or db_storage.")
    p_wx.add_argument("--self-name", default="Me", help="Display name for your own messages.")
    p_wx.add_argument("--tz-offset", type=int, default=8, help="Local timezone offset from UTC in hours (default 8).")
    p_wx.add_argument("--full", action="store_true", help="Force full re-decrypt and FTS rebuild.")

    p_ph = sync_sub.add_parser("photos", help="Index metadata-only photo EXIF (timestamps + GPS) from a folder.")
    p_ph.add_argument("folder", type=Path, help="Local photo folder to scan recursively.")
    p_ph.add_argument("--vault", type=Path, default=_default_vault(), help="Private vault directory.")
    p_ph.add_argument("--self-name", default="Me", help="Display name for photo author.")
    p_ph.add_argument("--tz-offset", type=int, default=8, help="Local timezone offset from UTC in hours (default 8).")

    p_mtp = sync_sub.add_parser("mtp", help="Scan a USB-connected Android/Samsung phone over Windows MTP (metadata only).")
    p_mtp.add_argument("--vault", type=Path, default=_default_vault(), help="Private vault directory.")
    p_mtp.add_argument("--folders", default="DCIM/Camera,DCIM/Trip", help="Comma-separated phone folders under Internal storage.")
    p_mtp.add_argument("--self-name", default="Me", help="Display name for photo author.")
    p_mtp.add_argument("--tz-offset", type=int, default=8, help="Local timezone offset from UTC in hours (default 8).")
    p_mtp.add_argument("--bucket-hours", type=int, default=2, help="Probe EXIF GPS once per N-hour bucket per day (default 2).")
    p_mtp.add_argument("--all", dest="scan_all", action="store_true", help="Probe EXIF on every single JPEG (slower).")

    # rebuild-stats
    p_rb = sub.add_parser("rebuild-stats", help="Upgrade schema and rebuild the fast threads behavioral summary table.")
    p_rb.add_argument("--db", type=Path, default=None)
    p_rb.add_argument("--vault", type=Path, default=None)

    # search
    p_search = sub.add_parser("search", help="Full-text search across your timeline.")
    p_search.add_argument("query", nargs="+", help="Search query.")
    p_search.add_argument("--db", type=Path, default=None)
    p_search.add_argument("--vault", type=Path, default=None)
    p_search.add_argument("--person", default=None)
    p_search.add_argument("--exclude-person", default=None)
    p_search.add_argument("--source", default=None)
    p_search.add_argument("--from", dest="date_from", default=None)
    p_search.add_argument("--to", dest="date_to", default=None)
    p_search.add_argument("--self", dest="self_only", action="store_true")
    p_search.add_argument("--text-only", action="store_true")
    p_search.add_argument("--group-by", choices=["thread"], default=None)
    p_search.add_argument("--no-groups", action="store_true")
    p_search.add_argument("--limit", type=int, default=15)

    # day
    p_day = sub.add_parser("day", help="Reconstruct what happened around a date (YYYY-MM-DD).")
    p_day.add_argument("date", help="YYYY-MM-DD")
    p_day.add_argument("--window", type=int, default=0)
    p_day.add_argument("--groups", action="store_true")
    p_day.add_argument("--limit", type=int, default=160)
    p_day.add_argument("--from-time", dest="time_from", default=None)
    p_day.add_argument("--to-time", dest="time_to", default=None)
    p_day.add_argument("--db", type=Path, default=None)
    p_day.add_argument("--vault", type=Path, default=None)

    # context
    p_ctx = sub.add_parser("context", help="Read surrounding thread messages for an event_id.")
    p_ctx.add_argument("event_id", type=int)
    p_ctx.add_argument("--before", type=int, default=12)
    p_ctx.add_argument("--after", type=int, default=12)
    p_ctx.add_argument("--db", type=Path, default=None)
    p_ctx.add_argument("--vault", type=Path, default=None)

    # person
    p_per = sub.add_parser("person", help="Summarize history with a person (fuzzy name match).")
    p_per.add_argument("name", nargs="+")
    p_per.add_argument("--limit", type=int, default=10)
    p_per.add_argument("--db", type=Path, default=None)
    p_per.add_argument("--vault", type=Path, default=None)

    # people
    p_ppl = sub.add_parser("people", help="List contacts with behavioral stats (burst, late_night, longevity, etc.).")
    p_ppl.add_argument("--sort", dest="sort_by", choices=["total", "burst", "late_night", "longevity", "recent", "first_contact"], default="total")
    p_ppl.add_argument("--from", dest="date_from", default=None)
    p_ppl.add_argument("--to", dest="date_to", default=None)
    p_ppl.add_argument("--min-msgs", type=int, default=30)
    p_ppl.add_argument("--min-days", type=int, default=1)
    p_ppl.add_argument("--max-days", type=int, default=None)
    p_ppl.add_argument("--min-self-ratio", type=float, default=None)
    p_ppl.add_argument("--max-self-ratio", type=float, default=None)
    p_ppl.add_argument("--groups", action="store_true")
    p_ppl.add_argument("--limit", type=int, default=30)
    p_ppl.add_argument("--db", type=Path, default=None)
    p_ppl.add_argument("--vault", type=Path, default=None)

    # timeline
    p_tl = sub.add_parser("timeline", help="Sample a person's full relationship arc or read chronologically.")
    p_tl.add_argument("person", nargs="+")
    p_tl.add_argument("--mode", choices=["arc", "chronological"], default="arc")
    p_tl.add_argument("--from", dest="date_from", default=None)
    p_tl.add_argument("--to", dest="date_to", default=None)
    p_tl.add_argument("--limit", type=int, default=60)
    p_tl.add_argument("--db", type=Path, default=None)
    p_tl.add_argument("--vault", type=Path, default=None)

    # places
    p_pl = sub.add_parser("places", help="Summarize geographic footprint and trips from GPS-tagged photos/locations.")
    p_pl.add_argument("--query", default=None)
    p_pl.add_argument("--from", dest="date_from", default=None)
    p_pl.add_argument("--to", dest="date_to", default=None)
    p_pl.add_argument("--group-by", choices=["trip", "country", "place"], default="trip")
    p_pl.add_argument("--source", default="photo")
    p_pl.add_argument("--include-home", action="store_true")
    p_pl.add_argument("--limit", type=int, default=100)
    p_pl.add_argument("--db", type=Path, default=None)
    p_pl.add_argument("--vault", type=Path, default=None)

    # profiles
    p_pr = sub.add_parser("profiles", help="List saved curated dossiers and corrections.")
    p_pr.add_argument("--query", default=None)
    p_pr.add_argument("--kind", choices=["person", "milestone", "place", "topic"], default=None)
    p_pr.add_argument("--limit", type=int, default=25)
    p_pr.add_argument("--db", type=Path, default=None)
    p_pr.add_argument("--vault", type=Path, default=None)

    # export-notes
    p_ex = sub.add_parser("export-notes", help="Export saved profiles to human-readable local Markdown files.")
    p_ex.add_argument("--out", type=Path, default=None, help="Output folder (default <vault>/notes).")
    p_ex.add_argument("--db", type=Path, default=None)
    p_ex.add_argument("--vault", type=Path, default=None)

    # on-this-day
    p_otd = sub.add_parser("on-this-day", help="Compare MM-DD across every year in the vault.")
    p_otd.add_argument("month_day", help="MM-DD (e.g. 12-31)")
    p_otd.add_argument("--groups", action="store_true")
    p_otd.add_argument("--db", type=Path, default=None)
    p_otd.add_argument("--vault", type=Path, default=None)

    # stats
    p_st = sub.add_parser("stats", help="Show archive coverage and counts.")
    p_st.add_argument("--db", type=Path, default=None)
    p_st.add_argument("--vault", type=Path, default=None)

    # mcp
    p_mcp = sub.add_parser("mcp", help="Run stdio MCP server.")
    p_mcp.add_argument("--db", type=Path, default=None)
    p_mcp.add_argument("--vault", type=Path, default=None)

    # install-hermes
    p_ih = sub.add_parser("install-hermes", help="Wire memlog MCP exclusively into local Hermes config.yaml.")
    p_ih.add_argument("--vault", type=Path, default=_default_vault())
    p_ih.add_argument("--config", type=Path, default=None)

    return p


def _print_json(obj: dict) -> None:
    sys.stdout.buffer.write((json.dumps(obj, ensure_ascii=False, indent=2) + "\n").encode("utf-8"))
    sys.stdout.buffer.flush()


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.cmd == "mcp":
        serve_stdio(_resolve_db(args))
        return

    if args.cmd == "sync":
        if args.source == "wechat":
            from memlog.adapters.wechat4 import sync_wechat4

            res = sync_wechat4(
                vault_dir=args.vault,
                wx_dir=args.wx_dir,
                self_name=args.self_name,
                tz_offset_hours=args.tz_offset,
                full_rebuild=args.full,
            )
            _print_json(res)
            return
        if args.source == "photos":
            from memlog.adapters.photos import sync_photos

            res = sync_photos(
                vault_dir=args.vault,
                photo_root=args.folder,
                self_name=args.self_name,
                tz_offset_hours=args.tz_offset,
            )
            _print_json(res)
            return
        if args.source == "mtp":
            from memlog.adapters.mtp_photos import sync_mtp_photos

            res = sync_mtp_photos(
                vault_dir=args.vault,
                folders=[f.strip() for f in args.folders.split(",") if f.strip()],
                self_name=args.self_name,
                tz_offset_hours=args.tz_offset,
                bucket_hours=args.bucket_hours,
                scan_all=args.scan_all,
            )
            _print_json(res)
            return

    if args.cmd == "install-hermes":
        _print_json(_install_hermes(args.vault, args.config))
        return

    db_path = _resolve_db(args)

    if args.cmd == "rebuild-stats":
        t0 = time.perf_counter()
        conn = open_db(db_path, readonly=False)
        try:
            n = rebuild_threads_table(conn)
            _print_json({"db": str(db_path), "threads_indexed": n, "elapsed_sec": round(time.perf_counter() - t0, 2)})
        finally:
            conn.close()
        return

    conn = open_db(db_path, readonly=True)
    try:
        if args.cmd == "search":
            _print_json(
                search_life(
                    conn,
                    query=" ".join(args.query),
                    person=args.person,
                    exclude_person=args.exclude_person,
                    source=args.source,
                    date_from=args.date_from,
                    date_to=args.date_to,
                    self_only=args.self_only,
                    text_only=args.text_only,
                    group_by=args.group_by,
                    include_groups=not args.no_groups,
                    limit=args.limit,
                )
            )
        elif args.cmd == "day":
            _print_json(
                day_snapshot(
                    conn,
                    args.date,
                    window_days=args.window,
                    include_groups=args.groups,
                    limit=args.limit,
                    time_from=args.time_from,
                    time_to=args.time_to,
                )
            )
        elif args.cmd == "context":
            _print_json(get_thread_context(conn, args.event_id, before=args.before, after=args.after))
        elif args.cmd == "person":
            _print_json(person_summary(conn, " ".join(args.name), limit=args.limit))
        elif args.cmd == "people":
            _print_json(
                list_people(
                    conn,
                    sort_by=args.sort_by,
                    date_from=args.date_from,
                    date_to=args.date_to,
                    min_messages=args.min_msgs,
                    min_active_days=args.min_days,
                    max_active_days=args.max_days,
                    min_self_ratio=args.min_self_ratio,
                    max_self_ratio=args.max_self_ratio,
                    include_groups=args.groups,
                    limit=args.limit,
                )
            )
        elif args.cmd == "timeline":
            _print_json(
                thread_timeline(
                    conn,
                    person=" ".join(args.person),
                    mode=args.mode,
                    date_from=args.date_from,
                    date_to=args.date_to,
                    limit=args.limit,
                )
            )
        elif args.cmd == "places":
            _print_json(
                list_places(
                    conn,
                    query=args.query,
                    date_from=args.date_from,
                    date_to=args.date_to,
                    group_by=args.group_by,
                    source=args.source,
                    include_home=args.include_home,
                    limit=args.limit,
                )
            )
        elif args.cmd == "profiles":
            _print_json(get_profiles(conn, query=args.query, kind=args.kind, limit=args.limit))
        elif args.cmd == "export-notes":
            out_dir = args.out or (db_path.parent / "notes")
            _print_json(export_profiles_markdown(conn, out_dir))
        elif args.cmd == "on-this-day":
            _print_json(on_this_day(conn, args.month_day, include_groups=args.groups))
        elif args.cmd == "stats":
            _print_json(life_stats(conn))
    finally:
        conn.close()
