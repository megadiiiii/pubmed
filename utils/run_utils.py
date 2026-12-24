"""Orchestration helpers: file discovery, batch chunking, and summary logging."""

from pathlib import Path

from config.settings import BASELINE_DIR, ETL_CFG, STAGING_DIR, UPDATE_DIR
from db.connection import get_file_md5, get_watermark
from utils.helpers import compute_md5
from utils.logger import get_logger

logger = get_logger(__name__)
XML_SUFFIX = ETL_CFG["xml_suffix"]


def filter_pending_files(
    paths: list[Path],
    strategy: str,
) -> list[Path]:
    """Filter XML files according to load strategy: full | inc-hash | inc-watermark."""
    if strategy == "full":
        return list(paths)

    if strategy == "inc-watermark":
        max_file, _ = get_watermark()
        if not max_file:
            return list(paths)
        return [p for p in paths if p.name > max_file]

    # inc-hash: reprocess when new, NULL checksum, or changed MD5
    pending: list[Path] = []
    for p in paths:
        stored_md5 = get_file_md5(p.name)
        if stored_md5 is None:
            pending.append(p)
            continue
        if p.exists() and compute_md5(p) != stored_md5:
            logger.info("MD5 changed | file=%s (will reprocess)", p.name)
            pending.append(p)
    return pending


def chunked(items: list, size: int) -> list[list]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def discover_xml_files(target: str, single_file: str | None = None) -> list[tuple[str, Path]]:
    """Return ordered list of (file_type, path): baseline first, then update ascending."""
    if single_file:
        p = Path(single_file)
        if not p.exists():
            raise FileNotFoundError(f"XML file not found: {p}")
        file_type = "update" if UPDATE_DIR in p.resolve().parents else "baseline"
        return [(file_type, p)]

    items: list[tuple[str, Path]] = []
    if target in ("baseline", "all") and BASELINE_DIR.exists():
        items.extend(("baseline", p) for p in sorted(BASELINE_DIR.glob(f"*{XML_SUFFIX}")))
    if target in ("update", "all") and UPDATE_DIR.exists():
        items.extend(("update", p) for p in sorted(UPDATE_DIR.glob(f"*{XML_SUFFIX}")))
    return items


def discover_staging_dirs(target: str = "all", single_file: str | None = None) -> list[tuple[str, Path]]:
    """Return ordered list of (file_type, staging_dir): baseline first, then update."""
    if single_file:
        stem = Path(single_file).name.replace(XML_SUFFIX, "")
        p = STAGING_DIR / stem
        if not p.exists():
            raise FileNotFoundError(f"Staging directory not found: {p}")
        file_type = "update" if (UPDATE_DIR / f"{stem}{XML_SUFFIX}").exists() else "baseline"
        return [(file_type, p)]
    if not STAGING_DIR.exists():
        return []

    items: list[tuple[str, Path]] = []
    for d in sorted(p for p in STAGING_DIR.iterdir() if p.is_dir()):
        file_name = f"{d.name}{XML_SUFFIX}"
        file_type = "update" if (UPDATE_DIR / file_name).exists() else "baseline"
        if target in ("all", file_type):
            items.append((file_type, d))
    items.sort(key=lambda pair: (0 if pair[0] == "baseline" else 1, pair[1].name))
    return items


def new_stats() -> dict:
    return {
        "processed": 0,
        "skipped": 0,
        "failed": 0,
        "articles": 0,
        "total_rows": 0,
        "deletes": 0,
        "max_date_revised": None,
        "extract_s": 0.0,
        "transform_s": 0.0,
        "load_s": 0.0,
    }


def add_stats(dst: dict, src: dict) -> None:
    for k in dst:
        if k == "max_date_revised":
            if src[k] and (dst[k] is None or src[k] > dst[k]):
                dst[k] = src[k]
        else:
            dst[k] += src[k]


def log_folder_summary(folder: str, stats: dict) -> None:
    logger.info("-" * 60)
    logger.info("FOLDER SUMMARY | %s", folder)
    logger.info(
        "  files          : processed=%d | skipped=%d | failed=%d",
        stats["processed"],
        stats["skipped"],
        stats["failed"],
    )
    logger.info("  rows           : articles=%d | deletes=%d", stats["articles"], stats["deletes"])
    logger.info("  extract_time   : %.2fs", stats["extract_s"])
    logger.info("  transform_time : %.2fs", stats["transform_s"])
    logger.info("  load_time      : %.2fs", stats["load_s"])


def log_total_summary(stats: dict, total_elapsed_s: float) -> None:
    def _pct(part: float) -> float:
        return (part / total_elapsed_s * 100.0) if total_elapsed_s > 0 else 0.0

    rps = stats["articles"] / total_elapsed_s if total_elapsed_s > 0 else 0.0
    total_rps = stats["total_rows"] / total_elapsed_s if total_elapsed_s > 0 else 0.0
    logger.info("=" * 60)
    logger.info("TOTAL SUMMARY")
    logger.info(
        "  files          : processed=%d | skipped=%d | failed=%d",
        stats["processed"],
        stats["skipped"],
        stats["failed"],
    )
    logger.info(
        "  rows           : articles=%d | affected_rows=%d | deletes=%d",
        stats["articles"],
        stats["total_rows"],
        stats["deletes"],
    )
    if stats.get("dwh_rows") is not None:
        diff = stats["total_rows"] - stats["dwh_rows"]
        if diff >= 0:
            logger.info("  total_dwh_rows : total=%d | affected_minus_dwh=%d", stats["dwh_rows"], diff)
        else:
            logger.info("  total_dwh_rows : total=%d", stats["dwh_rows"])
    if stats.get("max_date_revised"):
        logger.info("  watermark      : max_date_revised=%s", stats["max_date_revised"])
    logger.info("  extract_time   : %.2fs (%.1f%%)", stats["extract_s"], _pct(stats["extract_s"]))
    logger.info("  transform_time : %.2fs (%.1f%%)", stats["transform_s"], _pct(stats["transform_s"]))
    logger.info("  load_time      : %.2fs (%.1f%%)", stats["load_s"], _pct(stats["load_s"]))
    logger.info("  total_time     : %.2fs", total_elapsed_s)
    logger.info("  throughput     : %.0f articles/s | %.0f rows/s", rps, total_rps)
    logger.info("=" * 60)
