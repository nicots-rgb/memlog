"""Metadata-only photo EXIF adapter for memlog (timestamps + GPS, no raw image storage)."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

from memlog.schema import open_db, rebuild_threads_table, set_meta, sync_fts_incremental

PHOTO_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".tif", ".tiff"}


def _dms_to_deg(dms: Any, ref: str) -> float | None:
    try:
        d = float(dms[0])
        m = float(dms[1])
        s = float(dms[2])
        deg = d + m / 60.0 + s / 3600.0
        if ref in ("S", "W"):
            deg = -deg
        return round(deg, 6)
    except Exception:
        return None


def extract_photo_exif(path: Path, local_tz: timezone) -> dict[str, Any] | None:
    """Extract capture timestamp, GPS coordinates, and camera model without storing pixels."""
    from PIL import Image, ExifTags

    dt: datetime | None = None
    lat: float | None = None
    lon: float | None = None
    camera = ""

    try:
        with Image.open(path) as img:
            exif = img.getexif()
            if exif:
                # DateTimeOriginal (36867) or DateTime (306)
                exif_ifd = exif.get_ifd(0x8769) or {}
                dt_str = exif_ifd.get(36867) or exif.get(306)
                if isinstance(dt_str, str):
                    try:
                        dt = datetime.strptime(dt_str.strip()[:19], "%Y:%m:%d %H:%M:%S").replace(tzinfo=local_tz)
                    except ValueError:
                        pass
                make = str(exif.get(271, "") or "").strip()
                model = str(exif.get(272, "") or "").strip()
                camera = " ".join(x for x in (make, model) if x)

                gps_ifd = exif.get_ifd(0x8825) or {}
                if gps_ifd:
                    gps_named = {ExifTags.GPSTAGS.get(k, k): v for k, v in gps_ifd.items()}
                    if "GPSLatitude" in gps_named and "GPSLatitudeRef" in gps_named:
                        lat = _dms_to_deg(gps_named["GPSLatitude"], str(gps_named["GPSLatitudeRef"]))
                    if "GPSLongitude" in gps_named and "GPSLongitudeRef" in gps_named:
                        lon = _dms_to_deg(gps_named["GPSLongitude"], str(gps_named["GPSLongitudeRef"]))
    except Exception:
        return None

    if dt is None:
        dt = datetime.fromtimestamp(path.stat().st_mtime, tz=local_tz)

    return {
        "ts": int(dt.timestamp()),
        "date_local": dt.strftime("%Y-%m-%d"),
        "time_local": dt.strftime("%H:%M:%S"),
        "lat": lat,
        "lon": lon,
        "camera": camera,
    }


def sync_photos(
    vault_dir: Path,
    photo_root: Path,
    self_name: str = "Me",
    tz_offset_hours: int = 8,
) -> dict[str, Any]:
    """Scan a local photo folder and index EXIF timestamps + GPS into <vault>/life.sqlite."""
    t0 = time.time()
    root = photo_root.resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"Photo folder not found: {root}")

    local_tz = timezone(timedelta(hours=tz_offset_hours))
    db_path = vault_dir / "life.sqlite"
    out = open_db(db_path, readonly=False)

    scanned = 0
    with_gps = 0
    batch = []
    inserted = 0

    for p in root.rglob("*"):
        if not p.is_file() or p.suffix.lower() not in PHOTO_EXTS:
            continue
        scanned += 1
        info = extract_photo_exif(p, local_tz)
        if not info:
            continue
        rel = p.relative_to(root).as_posix()
        loc_str = None
        if info["lat"] is not None and info["lon"] is not None:
            with_gps += 1
            loc_str = f"GPS({info['lat']:.4f}, {info['lon']:.4f})"
        txt = f"[Photo] {p.name}" + (f" @ {loc_str}" if loc_str else "")
        meta = json.dumps({"rel_path": rel, "camera": info["camera"]}, ensure_ascii=False)
        batch.append(
            (
                "photo",
                f"photo:{rel}",
                info["ts"],
                info["date_local"],
                info["time_local"],
                "photos",
                "Photos",
                0,
                "self",
                self_name,
                1,
                "photo",
                txt,
                loc_str,
                info["lat"],
                info["lon"],
                meta,
            )
        )
        if len(batch) >= 2000:
            cur = out.executemany(
                """
                INSERT OR IGNORE INTO events
                (source, source_id, ts, date_local, time_local, thread_id, thread_name, is_group,
                 sender_id, sender_name, is_self, event_type, text, location_name, lat, lon, meta_json)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                batch,
            )
            inserted += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            batch.clear()

    if batch:
        cur = out.executemany(
            """
            INSERT OR IGNORE INTO events
            (source, source_id, ts, date_local, time_local, thread_id, thread_name, is_group,
             sender_id, sender_name, is_self, event_type, text, location_name, lat, lon, meta_json)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            batch,
        )
        inserted += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

    fts_added = sync_fts_incremental(out, rebuild=False)
    if inserted > 0:
        rebuild_threads_table(out)
    set_meta(out, "last_sync_at", datetime.now(local_tz).isoformat())
    out.commit()
    out.close()

    return {
        "source": "photos",
        "folder": str(root),
        "scanned": scanned,
        "new_events": inserted,
        "with_gps": with_gps,
        "fts_indexed": fts_added,
        "elapsed_sec": round(time.time() - t0, 2),
    }
