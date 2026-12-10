"""Local secret storage using Windows DPAPI (user-scoped) with POSIX fallback."""

from __future__ import annotations

import ctypes
import ctypes.wintypes as wt
import os
import sys
from pathlib import Path


class _DATA_BLOB(ctypes.Structure):
    _fields_ = [("cbData", wt.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]


def protect_bytes(data: bytes, description: str = "memlog") -> bytes:
    """Encrypt bytes to the current Windows user via DPAPI (or return raw on POSIX)."""
    if sys.platform != "win32":
        return data
    crypt32 = ctypes.windll.crypt32
    k32 = ctypes.windll.kernel32
    buf = ctypes.create_string_buffer(data, len(data))
    blob_in = _DATA_BLOB(len(data), buf)
    blob_out = _DATA_BLOB()
    ok = crypt32.CryptProtectData(
        ctypes.byref(blob_in),
        description,
        None,
        None,
        None,
        0,
        ctypes.byref(blob_out),
    )
    if not ok:
        raise OSError(f"CryptProtectData failed: {ctypes.GetLastError()}")
    try:
        return ctypes.string_at(blob_out.pbData, blob_out.cbData)
    finally:
        k32.LocalFree(blob_out.pbData)


def unprotect_bytes(blob: bytes) -> bytes:
    """Decrypt DPAPI bytes for the current Windows user (or return raw on POSIX)."""
    if sys.platform != "win32":
        return blob
    crypt32 = ctypes.windll.crypt32
    k32 = ctypes.windll.kernel32
    buf = ctypes.create_string_buffer(blob, len(blob))
    blob_in = _DATA_BLOB(len(blob), buf)
    blob_out = _DATA_BLOB()
    ok = crypt32.CryptUnprotectData(
        ctypes.byref(blob_in),
        None,
        None,
        None,
        None,
        0,
        ctypes.byref(blob_out),
    )
    if not ok:
        raise OSError(f"CryptUnprotectData failed: {ctypes.GetLastError()}")
    try:
        return ctypes.string_at(blob_out.pbData, blob_out.cbData)
    finally:
        k32.LocalFree(blob_out.pbData)


def write_secret_file(path: Path, data: bytes, description: str = "memlog") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    enc = protect_bytes(data, description=description)
    path.write_bytes(enc)
    if sys.platform != "win32":
        os.chmod(path, 0o600)


def read_secret_file(path: Path) -> bytes:
    return unprotect_bytes(path.read_bytes())
