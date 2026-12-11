"""Command-line interface for memlog v1.0."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from memlog import __version__
from memlog.mcp_server import default_db_path, serve_stdio
from memlog.schema import (
    day_snapshot,
    encounters,
    export_profiles_markdown,
    fetch_detail,
    get_profiles,
    get_thread_context,
    life_stats,
    list_people,
    list_places,
    on_this_day,
    open_db,
    person_summary,
    rebuild_threads_table,
    resolve_person,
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


def _install_sync_task(vault_dir: Path, self_name: str, every_hours: int = 4, task_name: str = "Memlog-Sync") -> dict:
    """Install a hidden Windows Scheduled Task to auto-sync PC-side sources silently."""
    if os.name != "nt":
        raise RuntimeError("install-sync-task is supported on Windows only.")
    repo_entry = Path(__file__).resolve().parent.parent / "memlog.py"
    pyw = Path(sys.executable).with_name("pythonw.exe")
    if not pyw.exists():
        pyw = Path(sys.executable)

    log_dir = vault_dir / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    runner = vault_dir / "run_memlog_sync.pyw"
    runner_src = (
        "import json, subprocess, sys\n"
        "from datetime import datetime\n"
        "from pathlib import Path\n"
        f"LOG = Path(r'{log_dir / 'sync-last.json'}')\n"
        f"CMD = [r'{Path(sys.executable)}', r'{repo_entry}', 'sync', 'all', '--vault', r'{vault_dir}', '--self-name', {self_name!r}]\n"
        "CREATE_NO_WINDOW = 0x08000000\n"
        "p = subprocess.run(CMD, capture_output=True, text=True, encoding='utf-8', errors='replace', creationflags=CREATE_NO_WINDOW)\n"
        "rec = {'ran_at': datetime.now().isoformat(), 'returncode': p.returncode, 'stdout': p.stdout[-4000:], 'stderr': p.stderr[-1500:]}\n"
        "LOG.write_text(json.dumps(rec, ensure_ascii=False, indent=2), encoding='utf-8')\n"
    )
    runner.write_text(runner_src, encoding="utf-8")

    ps = (
        "$ErrorActionPreference = 'Stop'; "
        f"$act = New-ScheduledTaskAction -Execute '{pyw}' -Argument '\"{runner}\"'; "
        f"$trig = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(5) -RepetitionInterval (New-TimeSpan -Hours {max(1, int(every_hours))}) -RepetitionDuration (New-TimeSpan -Days 3650); "
        f"$set = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Minutes 20); "
        f"Register-ScheduledTask -TaskName '{task_name}' -Action $act -Trigger $trig -Settings $set -Description 'memlog silent incremental sync (WeChat, Telegram, Google)' -Force | Out-Null; "
        f"(Get-ScheduledTask -TaskName '{task_name}').State.ToString()"
    )
    res = subprocess.run(
        ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", ps],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if res.returncode != 0:
        raise RuntimeError(f"Scheduled task registration failed: {res.stderr.strip()}")
    return {
        "task_name": task_name,
        "state": res.stdout.strip(),
        "every_hours": every_hours,
        "runner": str(runner),
        "log": str(log_dir / "sync-last.json"),
    }


def _sync_all(vault_dir: Path, self_name: str, tz_offset_hours: int = 8) -> dict:
    """Run incremental sync across every configured PC-side source (never fails the batch if one source is offline)."""
    t0 = time.time()
    report: dict[str, object] = {"vault": str(vault_dir), "results": {}}
    results: dict[str, object] = {}

    # 1. WeChat 4.x (always attempted if local WeChat exists)
    try:
        from memlog.adapters.wechat4 import sync_wechat4

        results["wechat"] = sync_wechat4(vault_dir=vault_dir, self_name=self_name, tz_offset_hours=tz_offset_hours)
    except Exception as e:
        results["wechat"] = {"status": "skipped_or_error", "error": str(e)}

    # 2. Personal Telegram DMs (only if local Telegram Reader is reachable)
    try:
        from memlog.adapters.telegram_mcp import sync_telegram_dms

        results["telegram"] = sync_telegram_dms(vault_dir=vault_dir, self_name=self_name, tz_offset_hours=tz_offset_hours)
    except Exception as e:
        results["telegram"] = {"status": "skipped_or_error", "error": str(e)}

    # 3. Google (Calendar + Gmail + Drive metadata — only if google-token.sec exists)
    if (vault_dir / "secrets" / "google-token.sec").exists():
        try:
            from memlog.adapters.google_workspace import sync_google

            results["google"] = sync_google(vault_dir=vault_dir, self_name=self_name, tz_offset_hours=tz_offset_hours)
        except Exception as e:
            results["google"] = {"status": "skipped_or_error", "error": str(e)}
    else:
        results["google"] = {"status": "not_configured", "hint": "Run 'memlog auth google' once to enable Gmail/Calendar/Drive sync."}

    report["results"] = results
    report["elapsed_sec"] = round(time.time() - t0, 2)
    return report


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="memlog", description="Local-first personal life timeline index and MCP server.")
    p.add_argument("--version", action="version", version=f"memlog {__version__}")
    sub = p.add_subparsers(dest="cmd", required=True)

    # sync
    p_sync = sub.add_parser("sync", help="Ingest or incrementally update local/personal sources into the vault.")
    sync_sub = p_sync.add_subparsers(dest="source", required=True)

    p_wx = sync_sub.add_parser("wechat", help="Sync local Windows WeChat 4.x chat history (read-only).")
    p_wx.add_argument("--vault", type=Path, default=_default_vault())
    p_wx.add_argument("--wx-dir", type=Path, default=None)
    p_wx.add_argument("--self-name", default="Me")
    p_wx.add_argument("--tz-offset", type=int, default=8)
    p_wx.add_argument("--full", action="store_true")

    p_ph = sync_sub.add_parser("photos", help="Index metadata-only photo EXIF (timestamps + GPS) from a folder.")
    p_ph.add_argument("folder", type=Path)
    p_ph.add_argument("--vault", type=Path, default=_default_vault())
    p_ph.add_argument("--self-name", default="Me")
    p_ph.add_argument("--tz-offset", type=int, default=8)

    p_mtp = sync_sub.add_parser("mtp", help="Scan a USB-connected Android/Samsung phone over Windows MTP (metadata only).")
    p_mtp.add_argument("--vault", type=Path, default=_default_vault())
    p_mtp.add_argument("--folders", default="DCIM/Camera,DCIM/Trip")
    p_mtp.add_argument("--self-name", default="Me")
    p_mtp.add_argument("--tz-offset", type=int, default=8)
    p_mtp.add_argument("--bucket-hours", type=int, default=2)
    p_mtp.add_argument("--all", dest="scan_all", action="store_true")

    p_tg = sync_sub.add_parser("telegram", help="Sync personal 1-on-1 Telegram DMs via local read-only Telegram MCP reader.")
    p_tg.add_argument("--vault", type=Path, default=_default_vault())
    p_tg.add_argument("--self-name", default="Me")
    p_tg.add_argument("--tz-offset", type=int, default=8)
    p_tg.add_argument("--reader-url", default="http://127.0.0.1:18766/mcp")
    p_tg.add_argument("--max-chats", type=int, default=120)
    p_tg.add_argument("--max-per-chat", type=int, default=500)
    p_tg.add_argument("--full", action="store_true")

    p_gg = sync_sub.add_parser("google", help="Sync personal Google Calendar, filtered Gmail, and Drive metadata (read-only).")
    p_gg.add_argument("--vault", type=Path, default=_default_vault())
    p_gg.add_argument("--self-name", default="Me")
    p_gg.add_argument("--tz-offset", type=int, default=8)
    p_gg.add_argument("--services", default="calendar,gmail,gdrive", help="Comma-separated: calendar,gmail,gdrive.")
    p_gg.add_argument("--gmail-years", type=int, default=5, help="Initial backfill horizon for Gmail in years (default 5).")
    p_gg.add_argument("--gmail-max", type=int, default=3000, help="Max Gmail messages per run (default 3000).")
    p_gg.add_argument("--full", action="store_true", help="Ignore incremental cursors and re-sync.")

    p_all = sync_sub.add_parser("all", help="Incrementally sync all configured PC-side sources (WeChat, Telegram, Google).")
    p_all.add_argument("--vault", type=Path, default=_default_vault())
    p_all.add_argument("--self-name", default="Me")
    p_all.add_argument("--tz-offset", type=int, default=8)

    # auth
    p_auth = sub.add_parser("auth", help="One-time local OAuth login for an external personal source.")
    auth_sub = p_auth.add_subparsers(dest="provider", required=True)
    p_ag = auth_sub.add_parser("google", help="Authorize read-only Gmail + Calendar + Drive via Desktop client_secret.json.")
    p_ag.add_argument("--vault", type=Path, default=_default_vault())
    p_ag.add_argument("--client-secret", type=Path, default=None, help="Path to client_secret.json (default <vault>/secrets/client_secret.json).")

    # rebuild-stats
    p_rb = sub.add_parser("rebuild-stats", help="Upgrade schema and rebuild the fast threads behavioral summary table.")
    p_rb.add_argument("--db", type=Path, default=None)
    p_rb.add_argument("--vault", type=Path, default=None)

    # search
    p_search = sub.add_parser("search", help="Full-text search across your timeline.")
    p_search.add_argument("query", nargs="+")
    p_search.add_argument("--db", type=Path, default=None)
    p_search.add_argument("--vault", type=Path, default=None)
    p_search.add_argument("--person", default=None)
    p_search.add_argument("--exclude-person", default=None)
    p_search.add_argument("--source", default=None)
    p_search.add_argument("--sources", default=None, help="Comma-separated sources (e.g. wechat,gmail,calendar).")
    p_search.add_argument("--category", default=None)
    p_search.add_argument("--exclude-categories", default=None)
    p_search.add_argument("--from", dest="date_from", default=None)
    p_search.add_argument("--to", dest="date_to", default=None)
    p_search.add_argument("--self", dest="self_only", action="store_true")
    p_search.add_argument("--text-only", action="store_true")
    p_search.add_argument("--with-context", action="store_true")
    p_search.add_argument("--group-by", choices=["thread"], default=None)
    p_search.add_argument("--no-groups", action="store_true")
    p_search.add_argument("--offset", type=int, default=0)
    p_search.add_argument("--limit", type=int, default=15)

    # day
    p_day = sub.add_parser("day", help="Reconstruct what happened around a date (YYYY-MM-DD).")
    p_day.add_argument("date")
    p_day.add_argument("--window", type=int, default=0)
    p_day.add_argument("--sources", default=None)
    p_day.add_argument("--groups", action="store_true")
    p_day.add_argument("--offset", type=int, default=0)
    p_day.add_argument("--limit", type=int, default=160)
    p_day.add_argument("--from-time", dest="time_from", default=None)
    p_day.add_argument("--to-time", dest="time_to", default=None)
    p_day.add_argument("--db", type=Path, default=None)
    p_day.add_argument("--vault", type=Path, default=None)

    # detail
    p_det = sub.add_parser("detail", help="Fetch full untruncated detail for any event_id (including lazy Gmail/Drive reads).")
    p_det.add_argument("event_id", type=int)
    p_det.add_argument("--context", type=int, default=6)
    p_det.add_argument("--db", type=Path, default=None)
    p_det.add_argument("--vault", type=Path, default=None)

    # context
    p_ctx = sub.add_parser("context", help="Read surrounding thread messages for an event_id.")
    p_ctx.add_argument("event_id", type=int)
    p_ctx.add_argument("--before", type=int, default=12)
    p_ctx.add_argument("--after", type=int, default=12)
    p_ctx.add_argument("--db", type=Path, default=None)
    p_ctx.add_argument("--vault", type=Path, default=None)

    # resolve
    p_res = sub.add_parser("resolve", help="Resolve a natural name or alias to ranked candidate threads.")
    p_res.add_argument("person", nargs="+")
    p_res.add_argument("--limit", type=int, default=10)
    p_res.add_argument("--db", type=Path, default=None)
    p_res.add_argument("--vault", type=Path, default=None)

    # person
    p_per = sub.add_parser("person", help="Summarize history with a person (alias-aware).")
    p_per.add_argument("name", nargs="+")
    p_per.add_argument("--limit", type=int, default=10)
    p_per.add_argument("--db", type=Path, default=None)
    p_per.add_argument("--vault", type=Path, default=None)

    # encounters
    p_enc = sub.add_parser("encounters", help="Reconstruct likely in-person meetups with a person (newest first).")
    p_enc.add_argument("person", nargs="+")
    p_enc.add_argument("--from", dest="date_from", default=None)
    p_enc.add_argument("--to", dest="date_to", default=None)
    p_enc.add_argument("--limit", type=int, default=25)
    p_enc.add_argument("--db", type=Path, default=None)
    p_enc.add_argument("--vault", type=Path, default=None)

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
    p_tl.add_argument("--offset", type=int, default=0)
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
    p_ex.add_argument("--out", type=Path, default=None)
    p_ex.add_argument("--db", type=Path, default=None)
    p_ex.add_argument("--vault", type=Path, default=None)

    # on-this-day
    p_otd = sub.add_parser("on-this-day", help="Compare MM-DD across every year in the vault.")
    p_otd.add_argument("month_day")
    p_otd.add_argument("--groups", action="store_true")
    p_otd.add_argument("--db", type=Path, default=None)
    p_otd.add_argument("--vault", type=Path, default=None)

    # stats
    p_st = sub.add_parser("stats", help="Show archive coverage, counts, and sync freshness.")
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

    # install-sync-task
    p_ist = sub.add_parser("install-sync-task", help="Register hidden Windows Scheduled Task for silent background sync.")
    p_ist.add_argument("--vault", type=Path, default=_default_vault())
    p_ist.add_argument("--self-name", default="Me")
    p_ist.add_argument("--every-hours", type=int, default=4)
    p_ist.add_argument("--task-name", default="Memlog-Sync")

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

    if args.cmd == "auth":
        if args.provider == "google":
            from memlog.adapters.google_workspace import authorize_google

            _print_json(authorize_google(vault_dir=args.vault, client_secret_path=args.client_secret))
            return

    if args.cmd == "sync":
        if args.source == "wechat":
            from memlog.adapters.wechat4 import sync_wechat4

            _print_json(
                sync_wechat4(
                    vault_dir=args.vault,
                    wx_dir=args.wx_dir,
                    self_name=args.self_name,
                    tz_offset_hours=args.tz_offset,
                    full_rebuild=args.full,
                )
            )
            return
        if args.source == "photos":
            from memlog.adapters.photos import sync_photos

            _print_json(
                sync_photos(
                    vault_dir=args.vault,
                    photo_root=args.folder,
                    self_name=args.self_name,
                    tz_offset_hours=args.tz_offset,
                )
            )
            return
        if args.source == "mtp":
            from memlog.adapters.mtp_photos import sync_mtp_photos

            _print_json(
                sync_mtp_photos(
                    vault_dir=args.vault,
                    folders=[f.strip() for f in args.folders.split(",") if f.strip()],
                    self_name=args.self_name,
                    tz_offset_hours=args.tz_offset,
                    bucket_hours=args.bucket_hours,
                    scan_all=args.scan_all,
                )
            )
            return
        if args.source == "telegram":
            from memlog.adapters.telegram_mcp import sync_telegram_dms

            _print_json(
                sync_telegram_dms(
                    vault_dir=args.vault,
                    self_name=args.self_name,
                    tz_offset_hours=args.tz_offset,
                    reader_url=args.reader_url,
                    max_chats=args.max_chats,
                    max_per_chat=args.max_per_chat,
                    full_rebuild=args.full,
                )
            )
            return
        if args.source == "google":
            from memlog.adapters.google_workspace import sync_google

            _print_json(
                sync_google(
                    vault_dir=args.vault,
                    self_name=args.self_name,
                    tz_offset_hours=args.tz_offset,
                    services=[s.strip() for s in args.services.split(",") if s.strip()],
                    gmail_years=args.gmail_years,
                    gmail_max=args.gmail_max,
                    full_rebuild=args.full,
                )
            )
            return
        if args.source == "all":
            _print_json(_sync_all(args.vault, self_name=args.self_name, tz_offset_hours=args.tz_offset))
            return

    if args.cmd == "install-hermes":
        _print_json(_install_hermes(args.vault, args.config))
        return

    if args.cmd == "install-sync-task":
        _print_json(_install_sync_task(args.vault, self_name=args.self_name, every_hours=args.every_hours, task_name=args.task_name))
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
                    sources=[s.strip() for s in args.sources.split(",") if s.strip()] if args.sources else None,
                    category=args.category,
                    exclude_categories=[c.strip() for c in args.exclude_categories.split(",") if c.strip()] if args.exclude_categories else None,
                    date_from=args.date_from,
                    date_to=args.date_to,
                    self_only=args.self_only,
                    text_only=args.text_only,
                    with_context=args.with_context,
                    group_by=args.group_by,
                    include_groups=not args.no_groups,
                    offset=args.offset,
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
                    sources=[s.strip() for s in args.sources.split(",") if s.strip()] if args.sources else None,
                    offset=args.offset,
                    limit=args.limit,
                    time_from=args.time_from,
                    time_to=args.time_to,
                )
            )
        elif args.cmd == "detail":
            _print_json(fetch_detail(conn, args.event_id, vault_dir=db_path.parent, context_window=args.context))
        elif args.cmd == "context":
            _print_json(get_thread_context(conn, args.event_id, before=args.before, after=args.after))
        elif args.cmd == "resolve":
            _print_json(resolve_person(conn, " ".join(args.person), limit=args.limit))
        elif args.cmd == "person":
            _print_json(person_summary(conn, person=" ".join(args.name), limit=args.limit))
        elif args.cmd == "encounters":
            _print_json(
                encounters(
                    conn,
                    person=" ".join(args.person),
                    date_from=args.date_from,
                    date_to=args.date_to,
                    limit=args.limit,
                )
            )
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
                    offset=args.offset,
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
