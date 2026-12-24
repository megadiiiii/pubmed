"""Reusable pure data helpers (text, int, month, deterministic hashing)."""

import hashlib
import re
import time
from pathlib import Path

from config.settings import ETL_CFG, MAPPING
from utils.logger import get_logger

logger = get_logger(__name__)

RULES = MAPPING["rules"]
MONTH_MAP = RULES["month_map"]
ORCID_REGEX = re.compile(RULES["orcid_regex"])


def retry(fn, label: str = "operation", max_retries: int | None = None, delay_s: float | None = None):
    """Run fn() with simple exponential backoff configured via config.yaml."""
    attempts = int(ETL_CFG["max_retries"] if max_retries is None else max_retries)
    base_delay = float(ETL_CFG["retry_delay_s"] if delay_s is None else delay_s)
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt >= attempts:
                logger.error("Retry exhausted | op=%s attempts=%d error=%s", label, attempts, exc)
                raise
            wait = base_delay * attempt
            logger.warning(
                "Retrying | op=%s attempt=%d/%d wait_s=%.1f error=%s",
                label,
                attempt,
                attempts,
                wait,
                exc,
            )
            time.sleep(wait)


def compute_md5(file_path: str | Path, chunk_size: int | None = None) -> str:
    """Stream-compute MD5 checksum of a file."""
    size = chunk_size or int(ETL_CFG["md5_chunk_size"])
    digest = hashlib.md5()
    with open(file_path, "rb") as f:
        while chunk := f.read(size):
            digest.update(chunk)
    return digest.hexdigest()


def clean_text(text: str | None) -> str | None:
    if text is None:
        return None
    cleaned = " ".join(text.split())
    return cleaned or None


def parse_int(val: str | None) -> int | None:
    if not val:
        return None
    try:
        return int(val.strip())
    except ValueError:
        return None


def parse_month(val: str | None) -> int | None:
    if not val:
        return None
    s = val.strip()
    if s.isdigit():
        m = int(s)
        return m if 1 <= m <= 12 else None
    return MONTH_MAP.get(s[:3].lower())


def sha256_short(parts: list[str]) -> str:
    payload = RULES["hash_separator"].join(p.strip().lower() for p in parts)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[: RULES["hash_length"]]


def normalize_orcid(orcid: str | None) -> str | None:
    """Extract canonical XXXX-XXXX-XXXX-XXXX ORCID ID (strips URL prefix if present)."""
    if not orcid:
        return None
    match = ORCID_REGEX.search(orcid)
    return match.group(0) if match else orcid.strip()


def make_author_key(
    orcid: str | None,
    last: str | None,
    fore: str | None,
    initials: str | None,
    collective: str | None,
) -> str:
    clean_orcid = normalize_orcid(orcid)
    if clean_orcid:
        return f"{RULES['orcid_prefix']}{clean_orcid}"
    return RULES["hash_prefix"] + sha256_short([last or "", fore or "", initials or "", collective or ""])
