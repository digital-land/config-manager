"""Limits for manual CSV imports and the per-host Assign Entities cache."""

import fcntl
import json
import tempfile
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

from flask import request, session
from werkzeug.exceptions import RequestEntityTooLarge

MAX_FILE_BYTES = 20 * 1024 * 1024
MAX_ROWS = 50000
CACHE_BYTES = 100 * 1024 * 1024
CACHE_FILES = 100
CACHE_SECONDS = 8 * 60 * 60
CACHE_DIR = Path(tempfile.gettempdir()) / "config-manager-flagged-resources"
_SESSION_KEY = "flagged_resource_cache_key"


def limit_import_request():
    # Apply before Flask parses or spools any multipart fields. Keep stricter
    # deployment limits, and allow a small envelope around the actual file.
    limit = MAX_FILE_BYTES + 64 * 1024
    if request.max_content_length is None or request.max_content_length > limit:
        request.max_content_length = limit


def read_upload(upload, limit=MAX_FILE_BYTES):
    contents = upload.read(limit + 1)
    if len(contents) > limit:
        raise RequestEntityTooLarge()
    return contents.decode("utf-8-sig")


@contextmanager
def _cache_files():
    # The app runs multiple Gunicorn processes. Serialise cleanup and quota
    # checks with writes so parallel imports cannot spend the same free space.
    CACHE_DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (CACHE_DIR / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        cutoff = time.time() - CACHE_SECONDS
        files = {}
        for path in CACHE_DIR.glob("*.json"):
            try:
                stat = path.stat()
            except FileNotFoundError:
                continue
            if stat.st_mtime <= cutoff:
                path.unlink(missing_ok=True)
            else:
                files[path.stem] = stat.st_size
        yield files


def store_rows(rows):
    payload = json.dumps(rows, ensure_ascii=False).encode("utf-8")
    previous = session.get(_SESSION_KEY)
    key = uuid.uuid4().hex
    try:
        with _cache_files() as files:
            if (
                len(files) >= CACHE_FILES
                or sum(files.values()) + len(payload) > CACHE_BYTES
            ):
                raise ValueError("CSV storage is full. Try again later.")
            path = CACHE_DIR / f"{key}.json"
            try:
                path.write_bytes(payload)
                if previous in files:
                    (CACHE_DIR / f"{previous}.json").unlink(missing_ok=True)
            except OSError:
                path.unlink(missing_ok=True)
                raise
    except OSError as exc:
        raise ValueError("Could not store this import. Try again later.") from exc
    session[_SESSION_KEY] = key


def load_rows():
    key = session.get(_SESSION_KEY)
    if not key:
        return []
    with _cache_files() as files:
        if key in files and files[key] <= CACHE_BYTES:
            try:
                return json.loads((CACHE_DIR / f"{key}.json").read_bytes())
            except (json.JSONDecodeError, UnicodeDecodeError):
                pass
        session.pop(_SESSION_KEY, None)
        return []
