"""Zero-dependency binary JPEG EXIF/GPS parser (works on truncated 64 KB headers)."""

from __future__ import annotations

import struct
from typing import Any


def _u16(buf: bytes, off: int, endian: str) -> int:
    return struct.unpack_from(endian + "H", buf, off)[0]


def _u32(buf: bytes, off: int, endian: str) -> int:
    return struct.unpack_from(endian + "I", buf, off)[0]


def _read_ifd(buf: bytes, tiff_start: int, ifd_off: int, endian: str) -> dict[int, tuple[int, int, int]]:
    """Return {tag_id: (type_id, count, value_or_offset_pos)}."""
    pos = tiff_start + ifd_off
    if pos + 2 > len(buf):
        return {}
    n = _u16(buf, pos, endian)
    out: dict[int, tuple[int, int, int]] = {}
    pos += 2
    for _ in range(n):
        if pos + 12 > len(buf):
            break
        tag, typ, cnt = struct.unpack_from(endian + "HHI", buf, pos)
        out[tag] = (typ, cnt, pos + 8)
        pos += 12
    return out


def _read_ascii(buf: bytes, tiff_start: int, typ: int, cnt: int, val_pos: int, endian: str) -> str:
    if typ != 2 or cnt <= 0:
        return ""
    if cnt <= 4:
        raw = buf[val_pos : val_pos + cnt]
    else:
        off = _u32(buf, val_pos, endian)
        start = tiff_start + off
        if start + cnt > len(buf):
            return ""
        raw = buf[start : start + cnt]
    return raw.split(b"\x00", 1)[0].decode("ascii", errors="ignore").strip()


def _read_rationals(buf: bytes, tiff_start: int, typ: int, cnt: int, val_pos: int, endian: str) -> list[float]:
    if typ not in (5, 10) or cnt <= 0:
        return []
    off = _u32(buf, val_pos, endian)
    start = tiff_start + off
    if start + cnt * 8 > len(buf):
        return []
    fmt = endian + ("II" if typ == 5 else "ii")
    vals = []
    for i in range(cnt):
        num, den = struct.unpack_from(fmt, buf, start + i * 8)
        vals.append(num / den if den else 0.0)
    return vals


def parse_jpeg_exif_header(buf: bytes) -> dict[str, Any]:
    """Parse DateTimeOriginal, Make, Model, and GPS (lat, lon) from a JPEG prefix buffer."""
    result: dict[str, Any] = {"datetime": "", "camera": "", "lat": None, "lon": None}
    if len(buf) < 16 or buf[0:2] != b"\xff\xd8":
        return result

    pos = 2
    tiff_start = -1
    while pos + 4 <= len(buf):
        if buf[pos] != 0xFF:
            break
        marker = buf[pos + 1]
        if marker in (0xD8, 0xD9, 0xDA):  # SOI, EOI, SOS
            break
        if marker == 0xFF:
            pos += 1
            continue
        seg_len = struct.unpack_from(">H", buf, pos + 2)[0]
        if seg_len < 2:
            break
        if marker == 0xE1 and buf[pos + 4 : pos + 10] == b"Exif\x00\x00":
            tiff_start = pos + 10
            break
        pos += 2 + seg_len

    if tiff_start < 0 or tiff_start + 8 > len(buf):
        return result

    byte_order = buf[tiff_start : tiff_start + 2]
    if byte_order == b"II":
        endian = "<"
    elif byte_order == b"MM":
        endian = ">"
    else:
        return result

    if _u16(buf, tiff_start + 2, endian) != 42:
        return result

    ifd0_off = _u32(buf, tiff_start + 4, endian)
    ifd0 = _read_ifd(buf, tiff_start, ifd0_off, endian)

    make = _read_ascii(buf, tiff_start, *ifd0[0x010F], endian) if 0x010F in ifd0 else ""
    model = _read_ascii(buf, tiff_start, *ifd0[0x0110], endian) if 0x0110 in ifd0 else ""
    result["camera"] = " ".join(x for x in (make, model) if x)
    dt_fallback = _read_ascii(buf, tiff_start, *ifd0[0x0132], endian) if 0x0132 in ifd0 else ""

    if 0x8769 in ifd0:
        exif_off = _u32(buf, ifd0[0x8769][2], endian)
        exif_ifd = _read_ifd(buf, tiff_start, exif_off, endian)
        dt_orig = _read_ascii(buf, tiff_start, *exif_ifd[0x9003], endian) if 0x9003 in exif_ifd else ""
        if not dt_orig and 0x9004 in exif_ifd:
            dt_orig = _read_ascii(buf, tiff_start, *exif_ifd[0x9004], endian)
        result["datetime"] = dt_orig or dt_fallback
    else:
        result["datetime"] = dt_fallback

    if 0x8825 in ifd0:
        gps_off = _u32(buf, ifd0[0x8825][2], endian)
        gps_ifd = _read_ifd(buf, tiff_start, gps_off, endian)
        if 1 in gps_ifd and 2 in gps_ifd and 3 in gps_ifd and 4 in gps_ifd:
            lat_ref = _read_ascii(buf, tiff_start, *gps_ifd[1], endian)
            lat_dms = _read_rationals(buf, tiff_start, *gps_ifd[2], endian)
            lon_ref = _read_ascii(buf, tiff_start, *gps_ifd[3], endian)
            lon_dms = _read_rationals(buf, tiff_start, *gps_ifd[4], endian)
            if len(lat_dms) == 3 and len(lon_dms) == 3:
                lat = lat_dms[0] + lat_dms[1] / 60.0 + lat_dms[2] / 3600.0
                lon = lon_dms[0] + lon_dms[1] / 60.0 + lon_dms[2] / 3600.0
                if lat_ref.upper() == "S":
                    lat = -lat
                if lon_ref.upper() == "W":
                    lon = -lon
                if -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0 and not (lat == 0.0 and lon == 0.0):
                    result["lat"] = round(lat, 6)
                    result["lon"] = round(lon, 6)

    return result
