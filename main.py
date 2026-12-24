"""PubMed ETL pipeline CLI entrypoint.

Modes (--mode):
  full          : process all files regardless of etl_file_log
  inc-watermark : skip files <= MAX(file_name) in etl_file_log (default, fastest)
  inc-hash      : skip SUCCESS files with matching MD5 checksum (reprocess changed/NULL)
"""

import argparse
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from config.settings import BASELINE_DIR, DB_TUNING, ETL_CFG, UPDATE_DIR
from db.connection import (
    finish_run,
    mark_files_failed_batch,
    mark_files_running_batch,
    mark_files_success_batch,
    start_run,
)
from utils.helpers import compute_md5
from utils.logger import get_logger
from utils.run_utils import (
    add_stats,
    chunked,
    discover_staging_dirs,
    discover_xml_files,
    filter_pending_files,
    log_folder_summary,
    log_total_summary,
    new_stats,
)

logger = get_logger(__name__)

XML_SUFFIX = ETL_CFG["xml_suffix"]
BATCH_FILES = max(1, int(ETL_CFG.get("batch_files", 10)))
EXTRACT_WORKERS = max(1, int(ETL_CFG.get("extract_workers", 8)))


def _resolve_strategy(strategy: str, force: bool) -> str:
    return "full" if force else strategy


def run_extract(target: str, single_file: str | None, strategy: str) -> None:
    from engine.extract import extract_parallel

    files = discover_xml_files(target, single_file)
    logger.info("Mode=extract | strategy=%s files=%d workers=%d", strategy, len(files), EXTRACT_WORKERS)
    t_all = time.perf_counter()
    total_stats = new_stats()

    for folder in ("baseline", "update"):
        folder_paths = [p for ft, p in files if ft == folder]
        if not folder_paths:
            continue
        f_stats = new_stats()
        pending = filter_pending_files(folder_paths, strategy)
        f_stats["skipped"] = len(folder_paths) - len(pending)

        if pending:
            results, ext_s = extract_parallel(pending, EXTRACT_WORKERS)
            f_stats["extract_s"] += ext_s
            for p in pending:
                f_stats["processed"] += 1
                f_stats["articles"] += results[p.name]["article_count"]
                f_stats["deletes"] += results[p.name]["delete_count"]

        log_folder_summary(folder, f_stats)
        add_stats(total_stats, f_stats)

    log_total_summary(total_stats, time.perf_counter() - t_all)


def run_transform(target: str, single_file: str | None) -> None:
    from engine.spark_session import create_spark_session
    from engine.transform import transform_staging_dirs

    items = discover_staging_dirs(target, single_file)
    logger.info("Mode=transform | staging_dirs=%d batch_files=%d", len(items), BATCH_FILES)
    if not items:
        return

    t_all = time.perf_counter()
    total_stats = new_stats()
    spark = create_spark_session()
    try:
        for batch in chunked([d for _, d in items], BATCH_FILES):
            t0 = time.perf_counter()
            transform_staging_dirs(spark, batch)
            total_stats["transform_s"] += time.perf_counter() - t0
            total_stats["processed"] += len(batch)
    finally:
        spark.stop()

    log_total_summary(total_stats, time.perf_counter() - t_all)


def run_load(target: str, single_file: str | None, strategy: str) -> None:
    from engine.load import load_batch
    from engine.spark_session import create_spark_session
    from engine.transform import transform_staging_dirs

    items = discover_staging_dirs(target, single_file)
    logger.info("Mode=load | strategy=%s staging_dirs=%d batch_files=%d", strategy, len(items), BATCH_FILES)
    if not items:
        return

    pending_pairs: list[tuple[str, Path, Path]] = []
    skipped = 0
    for folder, d in items:
        fname = f"{d.name}{XML_SUFFIX}"
        src_dir = UPDATE_DIR if folder == "update" else BASELINE_DIR
        xml_path = src_dir / fname
        if filter_pending_files([xml_path], strategy):
            pending_pairs.append((folder, d, xml_path))
        else:
            skipped += 1

    total_stats = new_stats()
    total_stats["skipped"] = skipped
    if not pending_pairs:
        log_total_summary(total_stats, 0.0)
        return

    t_all = time.perf_counter()
    spark = create_spark_session()
    try:
        for batch_idx, batch in enumerate(chunked(pending_pairs, BATCH_FILES), start=1):
            batch_names = [f"{d.name}{XML_SUFFIX}" for _, d, _ in batch]
            mark_files_running_batch([
                (f"{d.name}{XML_SUFFIX}", ft, compute_md5(xp) if xp.exists() else None)
                for ft, d, xp in batch
            ])
            try:
                t_trf = time.perf_counter()
                valid_dfs, deletes_df = transform_staging_dirs(
                    spark,
                    [d for _, d, _ in batch],
                    batch_label=f"load_b{batch_idx}",
                )
                total_stats["transform_s"] += time.perf_counter() - t_trf

                t_load = time.perf_counter()
                counts = load_batch(valid_dfs, deletes_df)
                total_stats["load_s"] += time.perf_counter() - t_load

                total_stats["processed"] += len(batch)
                total_stats["articles"] += counts.get("fact_publications", 0)
                total_stats["deletes"] += counts.get("deletes", 0)
                mark_files_success_batch([(name, 0, 0, None) for name in batch_names])
            except Exception as exc:
                total_stats["failed"] += len(batch)
                mark_files_failed_batch(batch_names, str(exc))
                raise
    finally:
        spark.stop()

    log_total_summary(total_stats, time.perf_counter() - t_all)


def run_full(target: str, single_file: str | None, strategy: str) -> None:
    from db.loader import count_dwh_rows, create_indexes, drop_indexes, truncate_dwh
    from engine.extract import extract_xml_to_parquet
    from engine.spark_session import create_spark_session

    files = discover_xml_files(target, single_file)
    logger.info(
        "Mode=full | strategy=%s files=%d extract_workers=%d batch_files=%d pipeline=overlapped",
        strategy,
        len(files),
        EXTRACT_WORKERS,
        BATCH_FILES,
    )
    if not files:
        return

    t_all = time.perf_counter()
    total_stats = new_stats()
    run_id = start_run(strategy, target)

    try:
        all_paths = [p for _, p in files]
        type_by_name = {p.name: ft for ft, p in files}
        pending_paths = filter_pending_files(all_paths, strategy)
        total_stats["skipped"] = len(all_paths) - len(pending_paths)

        if not pending_paths:
            finish_run(run_id, "SUCCESS", total_stats)
            log_total_summary(total_stats, time.perf_counter() - t_all)
            return

        # Pipeline: extract runs in parallel processes; Spark transforms & loads batches
        # strictly in pending_paths order (baseline first, then updatefiles ascending).
        # For full loads, drop secondary indexes before loading and rebuild them after.
        manage_indexes = strategy == "full"
        if manage_indexes:
            drop_indexes()
            if target == "all" and not single_file and DB_TUNING.get("truncate_on_full"):
                truncate_dwh()

        spark = create_spark_session()
        try:
            with ProcessPoolExecutor(max_workers=min(EXTRACT_WORKERS, len(pending_paths))) as pool:
                futures = [(p, pool.submit(extract_xml_to_parquet, p)) for p in pending_paths]
                ready_buffer: list[tuple[Path, dict]] = []
                batch_idx = 0

                for xml_path, fut in futures:
                    try:
                        res = fut.result()
                    except Exception as exc:
                        total_stats["failed"] += 1
                        mark_files_running_batch(
                            [(xml_path.name, type_by_name[xml_path.name], None)],
                            run_id=run_id,
                        )
                        mark_files_failed_batch([xml_path.name], str(exc))
                        continue
                    total_stats["extract_s"] += res["elapsed_s"]
                    ready_buffer.append((xml_path, res))

                    if len(ready_buffer) >= BATCH_FILES:
                        batch_idx += 1
                        batch = ready_buffer
                        ready_buffer = []
                        _process_ready_batch(spark, batch, type_by_name, batch_idx, total_stats, run_id)

                if ready_buffer:
                    batch_idx += 1
                    _process_ready_batch(spark, ready_buffer, type_by_name, batch_idx, total_stats, run_id)
        finally:
            spark.stop()
            if manage_indexes:
                create_indexes()

        total_stats["dwh_rows"] = count_dwh_rows()
        run_status = "FAILED" if total_stats["failed"] > 0 else "SUCCESS"
        run_err = f"{total_stats['failed']} file(s) failed" if total_stats["failed"] > 0 else None
        finish_run(run_id, run_status, total_stats, run_err)
    except Exception as exc:
        finish_run(run_id, "FAILED", total_stats, str(exc))
        raise

    log_total_summary(total_stats, time.perf_counter() - t_all)


def _process_ready_batch(
    spark,
    batch: list[tuple[Path, dict]],
    type_by_name: dict,
    batch_idx: int,
    total_stats: dict,
    run_id: int | None = None,
) -> None:
    from engine.load import load_batch
    from engine.transform import transform_staging_dirs

    batch_paths = [p for p, _ in batch]
    batch_names = [p.name for p in batch_paths]
    logger.info("BATCH %d | files=%d (%s..%s)", batch_idx, len(batch_paths), batch_names[0], batch_names[-1])

    mark_files_running_batch(
        [(p.name, type_by_name[p.name], compute_md5(p)) for p in batch_paths],
        run_id=run_id,
    )
    try:
        t_trf = time.perf_counter()
        staging_dirs = [res["output_dir"] for _, res in batch]
        valid_dfs, deletes_df = transform_staging_dirs(spark, staging_dirs, batch_label=f"full_b{batch_idx}")
        total_stats["transform_s"] += time.perf_counter() - t_trf

        t_load = time.perf_counter()
        counts = load_batch(valid_dfs, deletes_df)
        total_stats["load_s"] += time.perf_counter() - t_load
        total_stats["total_rows"] += sum(counts.values())

        success_rows = []
        for p, res in batch:
            total_stats["processed"] += 1
            total_stats["articles"] += res["article_count"]
            total_stats["deletes"] += res["delete_count"]
            rev = res["max_date_revised"]
            if rev and (total_stats["max_date_revised"] is None or rev > total_stats["max_date_revised"]):
                total_stats["max_date_revised"] = rev
            success_rows.append((p.name, res["article_count"], res["delete_count"], rev))
        mark_files_success_batch(success_rows)
    except Exception as exc:
        total_stats["failed"] += len(batch_paths)
        mark_files_failed_batch(batch_names, str(exc))
        logger.error("Skipping failed batch | batch=%d files=%s error=%s", batch_idx, batch_names, exc)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PubMed ETL Pipeline")
    parser.add_argument(
        "--mode",
        choices=("full", "inc-watermark", "inc-hash"),
        default="inc-watermark",
        help="Pipeline load mode (default: inc-watermark).",
    )
    parser.add_argument("--target", choices=("baseline", "update", "all"), default="all")
    parser.add_argument("--file", default=None, help="Single XML path.")
    parser.add_argument("--force", action="store_true", help="Alias for --mode full.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    strategy = _resolve_strategy(args.mode, args.force)
    run_full(args.target, args.file, strategy)


if __name__ == "__main__":
    main()
