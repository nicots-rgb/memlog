# memlog

> **Personal software / reference repo.** I built `memlog` for my own Windows workstation so an offline local LLM (Hermes + Qwen4) can search years of my personal history across WeChat 4.x, USB MTP phone photos, personal Telegram DMs, Google Calendar, filtered Gmail, and Google Drive without uploading private history to cloud AI providers. Shared as-is as a readable reference and fork-to-adapt adapter pattern: swap in your own importers for your setup. It is not packaged as a cross-platform product, and I am not taking feature requests.

Local-first personal life timeline index, relationship/discovery engine, and MCP server designed for offline local LLMs (`v1.0.0`).

Pull your digital breadcrumbs (**WeChat chat history, phone photo EXIF/GPS with offline GeoNames, personal Telegram DMs, Google Calendar, filtered Gmail, and Google Drive metadata**) into a single private SQLite + FTS5 vault on your own machine, and query a decade of life history in milliseconds without sending personal history to cloud AI providers.

## Hybrid Privacy Architecture

- **Code and data are strictly separated.** Your private vault (default `~/life-archive/`) lives outside this repository and holds `life.sqlite`, local caches, and Windows DPAPI-protected keys (`secrets/`).
- **Immutable raw vault (`events`):** Only `memlog sync` writes raw events. All query tools open `life.sqlite` in `mode=ro`.
- **Curated memory & alias layer (`profiles` + `profile_revisions`):** Your local assistant can save synthesized dossiers, nickname/display-name aliases, and user-verified corrections separately from raw history, with automatic revision archiving and freshness tracking.
- **Hybrid selective access:** Lightweight metadata + snippets stay indexed locally (`<20 ms`, offline during chat) with `sources=[...]` and `hits_by_source` triage; full Gmail bodies and Drive document contents are fetched lazily on demand ONLY when the assistant calls `fetch_detail(event_id)`.

## Quick Start

```bash
# Optional dependencies for WeChat 4.x decryption and local folder EXIF scanning
pip install pycryptodome zstandard Pillow

# 1. Sync local Windows WeChat 4.x history (read-only, DPAPI-cached keys)
python memlog.py sync wechat --self-name "YourName"

# 2. Index phone photo timestamps & GPS over USB MTP (Windows, metadata-only, zero raw copies)
python memlog.py sync mtp --self-name "YourName" --folders "DCIM/Camera,DCIM/Trip"

# 3. (Optional) Sync personal 1-on-1 Telegram DMs via a local read-only Telegram MCP reader
python memlog.py sync telegram --self-name "YourName"

# 4. (Optional) One-time read-only Google OAuth login (Calendar + filtered Gmail + Drive metadata)
#    Drop Desktop OAuth client_secret.json into ~/life-archive/secrets/client_secret.json, then:
python memlog.py auth google
python memlog.py sync google --self-name "YourName"

# 5. Sync all configured PC-side sources & register silent background auto-sync (Windows)
python memlog.py sync all --self-name "YourName"
python memlog.py install-sync-task --self-name "YourName" --every-hours 4

# 6. Wire exclusively into local Hermes
python memlog.py install-hermes
```

## MCP Tools (`v1.0.0`, 14 Unified Tools)

| Tool | Purpose |
|---|---|
| `day_snapshot` | Reconstruct `YYYY-MM-DD` with capped per-source anchor buckets (`calendar`, `photo`, `gmail`, `gdrive`, `location_pins`), `sources` filter, and `offset`/`next_offset` pagination |
| `search_life` | CJK-aware BM25 search returning `hits_by_source` across all sources, plus `sources=[...]`, `category`, `text_only`, `with_context=true`, `exclude_person`, and `group_by="thread"` |
| `fetch_detail` | Unified lazy detail reader for any `event_id` (expanded chat window, untruncated text, or on-demand Gmail body / Drive doc text) |
| `get_thread_context` | Pull surrounding conversation turns before/after any `event_id` |
| `resolve_person` | Alias + word-boundary + volume-ranked person resolver (`ambiguous` flag for nickname/emoji display names) |
| `person_summary` | Fast alias-aware dossier: `saved_profile`, cadence, opening + `peak_month_sample` + recent msgs, paired pin context, cross-chat mentions |
| `encounters` | One-call `"when did I last see X?"` combining paired location pins, arrival/RSVP cues, Calendar overlap, and co-dated photo GPS clusters |
| `thread_timeline` | Sample a relationship's full arc (`mode="arc"`) or read chronologically with `date_from`/`date_to` and `offset`/`next_offset` |
| `list_people` | Behavioral radar across WeChat + Telegram contacts (`total`, `burst`, `late_night`, `longevity`, `recent`, `first_contact`) |
| `list_places` | Travel & geographic footprint (`trip`, `country`, `place`) with auto home-base exclusion and GPS-distance domestic trip splitting |
| `on_this_day` | Compare `MM-DD` across every year in your vault |
| `life_stats` | Indexed date range, per-source counts, yearly counts, saved profiles, and `sync_freshness` (including 60-day `photo_sync_due` nudge) |
| `get_profiles` | List or search curated dossiers, aliases, and user-verified corrections |
| `save_profile` | Save/update dossiers, `aliases` + `thread` bindings, and corrections (`null` deletes a fact key; raw `events` untouched) |

## Running Tests

```bash
python -m unittest discover -s tests -v
```

## License

MIT
