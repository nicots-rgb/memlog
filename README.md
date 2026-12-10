# memlog

Local-first personal life timeline index, relationship/discovery engine, and MCP server designed for offline local LLMs.

Drop your digital breadcrumbs (WeChat chat history, photo EXIF timestamps + GPS, and additional adapters over time) into a single private SQLite + FTS5 database on your own machine, and query years of life history in milliseconds without sending personal messages to cloud AI providers.

## Two-Layer Privacy Architecture

- **Code and data are strictly separated.** Your private vault (default `~/life-archive/`) lives outside this repository and holds `life.sqlite`, read-only source snapshots, and DPAPI-protected local keys.
- **Immutable raw vault (`events`):** Only `memlog sync` ever writes raw events. All query tools open `life.sqlite` in `mode=ro`.
- **Curated memory layer (`profiles` + `profile_revisions`):** Your local assistant can save synthesized dossiers and user-verified corrections separately from raw history, with automatic revision archiving and freshness tracking.
- **Built for local models.** Designed to pair with an offline assistant (such as Hermes + a local OpenAI-compatible server) so queries about personal messages never leave your machine.

## Quick Start

```bash
# Optional dependencies for WeChat 4.x decryption and photo EXIF scanning
pip install pycryptodome zstandard Pillow

# 1. Sync local Windows WeChat 4.x history into ~/life-archive/life.sqlite
python memlog.py sync wechat --self-name "YourName"

# 2a. (Optional) Index photo timestamps & GPS metadata directly from a USB-connected Android/Samsung phone (Windows MTP, zero raw copies)
python memlog.py sync mtp --self-name "YourName" --folders "DCIM/Camera,DCIM/Trip"

# 2b. (Optional) Or index photo timestamps & GPS metadata from a local folder
python memlog.py sync photos "D:/PhoneBackup/DCIM/Camera" --self-name "YourName"

# 3. Query from the CLI
python memlog.py stats
python memlog.py day 2025-12-31
python memlog.py on-this-day 12-10
python memlog.py places --group-by country
python memlog.py places --group-by trip
python memlog.py people --sort burst --min-msgs 100
python memlog.py timeline "Jordan" --mode arc
python memlog.py search "birthday" --text-only --group-by thread --no-groups
python memlog.py export-notes
```

## Wiring into Local Hermes

```bash
python memlog.py install-hermes
```

This backs up `config.yaml` and registers `memlog` under `mcp_servers:` pointing strictly at your local `life.sqlite`.

## MCP Tools (v0.2.2)

| Tool | Purpose |
|---|---|
| `day_snapshot` | Reconstruct what happened on/around `YYYY-MM-DD` (supports `time_from`/`time_to` slicing) |
| `search_life` | CJK-aware BM25 search with `text_only`, `exclude_person`, and `group_by="thread"` discovery |
| `get_thread_context` | Pull surrounding conversation turns before/after any `event_id` |
| `person_summary` | Fast `<5ms` person dossier: saved profile, monthly cadence, opening/peak/recent msgs, cross-chat mentions |
| `thread_timeline` | Sample a relationship's full arc in one call (`mode="arc"`) or read chronologically over a date slice |
| `list_people` | Behavioral radar across all contacts (`burst`, `late_night`, `longevity`, `total`, `recent`, `first_contact`) |
| `list_places` | Travel & geographic footprint summary (`trip`, `country`, `place`) from offline-geocoded photo GPS |
| `on_this_day` | Compare `MM-DD` across every year in your vault |
| `life_stats` | Inspect indexed date range, sources, yearly counts, location pins, and saved profile count |
| `get_profiles` | List or search curated dossiers and user-verified corrections |
| `save_profile` | Save/update curated dossiers & corrections with revision archiving (never touches raw `events`) |

## License

MIT
