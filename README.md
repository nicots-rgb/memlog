# memlog

Local-first personal life timeline index and read-only MCP server designed for offline local LLMs.

Drop your digital breadcrumbs (WeChat chat history, photo EXIF timestamps + GPS, and additional adapters over time) into a single private SQLite + FTS5 database on your own machine, and query years of life history in milliseconds without sending personal messages to cloud AI providers.

## Privacy by Design

- **Code and data are strictly separated.** Your private vault (default `~/life-archive/`) lives outside this repository and holds `life.sqlite`, read-only source snapshots, and DPAPI-protected local keys.
- **Read-only MCP server.** The MCP server opens `life.sqlite` in `mode=ro` and exposes zero write or network capabilities.
- **Built for local models.** Designed to pair with an offline assistant (such as Hermes + a local OpenAI-compatible server) so queries about personal messages never leave your machine.

## Quick Start

```bash
# Optional dependencies for WeChat 4.x decryption and photo EXIF scanning
pip install pycryptodome zstandard Pillow

# 1. Sync local Windows WeChat 4.x history into ~/life-archive/life.sqlite
python memlog.py sync wechat --self-name "YourName"

# 2. (Optional) Index photo timestamps & GPS metadata from a local folder (no raw images copied)
python memlog.py sync photos "D:/PhoneBackup/DCIM/Camera" --self-name "YourName"

# 3. Query from the CLI
python memlog.py stats
python memlog.py day 2025-12-31
python memlog.py on-this-day 12-10
python memlog.py search "birthday" --person "Alex"
```

## Wiring into Local Hermes

```bash
python memlog.py install-hermes
```

This backs up `config.yaml` and registers `memlog` under `mcp_servers:` pointing strictly at your local `life.sqlite`.

## MCP Tools

| Tool | Purpose |
|---|---|
| `day_snapshot` | Reconstruct what happened around `YYYY-MM-DD` (locations, active 1-on-1 chats, group counts, timeline) |
| `search_life` | CJK-aware BM25 full-text search across English, Spanish, Chinese, and locations |
| `get_thread_context` | Pull surrounding conversation turns before/after any `event_id` |
| `person_summary` | Fuzzy-match a contact/remark/nickname and summarize activity by year + recent messages |
| `on_this_day` | Compare `MM-DD` across every year in your vault |
| `life_stats` | Inspect indexed date range, sources, yearly counts, and top contacts |

## License

MIT
