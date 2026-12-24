"""Stream PubMed .xml.gz files into staging Parquet files (config-driven, atomic)."""

import gzip
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from lxml import etree

from config.settings import ETL_CFG, MAPPING, QUARANTINE_DIR, STAGING_DIR
from engine.xml_parser import parse_article
from utils.helpers import compute_md5, parse_int
from utils.logger import get_logger

logger = get_logger(__name__)

TABLES_CFG = MAPPING["tables"]
SINGLE_ROW_KEYS = tuple(TABLES_CFG["single_row"])
LIST_KEYS = tuple(TABLES_CFG["list_rows"])
DELETE_TABLE = TABLES_CFG["delete_table"]
BUCKET_NAMES = SINGLE_ROW_KEYS + LIST_KEYS + (DELETE_TABLE,)


def write_parquet_atomic(rows: list[dict], out_path: Path) -> None:
    if not rows:
        return
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_suffix(ETL_CFG["parquet_tmp_suffix"])
    pq.write_table(
        pa.Table.from_pylist(rows),
        tmp_path,
        compression=ETL_CFG["parquet_compression"],
    )
    tmp_path.replace(out_path)


def extract_xml_to_parquet(xml_path: str | Path, output_dir: Path | None = None) -> dict:
    """Parse one PubMed .xml.gz file (articles + DeleteCitation) to Parquet."""
    xml_path = Path(xml_path)
    out_root = (output_dir or STAGING_DIR) / xml_path.name.replace(ETL_CFG["xml_suffix"], "")
    out_root.mkdir(parents=True, exist_ok=True)

    xml_cfg = MAPPING["xml"]
    article_tag = xml_cfg["article_root"]
    delete_tag = xml_cfg["delete_root"]
    delete_pmid_tag = xml_cfg["delete_pmid"]

    buckets: dict[str, list[dict]] = {name: [] for name in BUCKET_NAMES}
    bad_rows: list[dict] = []
    max_date_revised: date | None = None

    t0 = time.perf_counter()
    log_interval = int(ETL_CFG["log_interval_rows"])
    logger.info("Extract started | file=%s log_interval=%d", xml_path.name, log_interval)

    with gzip.open(xml_path, "rb") as f:
        for _, elem in etree.iterparse(f, events=("end",), tag=(article_tag, delete_tag)):
            if elem.tag == delete_tag:
                for pmid_el in elem.findall(delete_pmid_tag):
                    pmid = parse_int(pmid_el.text)
                    if pmid is not None:
                        buckets[DELETE_TABLE].append({"pmid": pmid, "source_file": xml_path.name})
            else:
                parsed = parse_article(elem, xml_path.name)
                if parsed is None:
                    pmid_el = elem.find(MAPPING["fact_publications"]["pmid"])
                    bad_rows.append({
                        "source_file": xml_path.name,
                        "reason": "invalid_pmid",
                        "raw_pmid": pmid_el.text.strip() if (pmid_el is not None and pmid_el.text) else None,
                    })
                else:
                    revised = parsed["fact_publications"]["date_revised"]
                    if revised and (max_date_revised is None or revised > max_date_revised):
                        max_date_revised = revised
                    for key in SINGLE_ROW_KEYS:
                        if parsed[key] is not None:
                            buckets[key].append(parsed[key])
                    for key in LIST_KEYS:
                        buckets[key].extend(parsed[key])

                    current_rows = len(buckets["fact_publications"])
                    if log_interval > 0 and current_rows % log_interval == 0:
                        logger.info("Extract progress | file=%s rows=%d", xml_path.name, current_rows)

            elem.clear()
            while elem.getprevious() is not None:
                del elem.getparent()[0]

    parquet_suffix = ETL_CFG["parquet_suffix"]
    for table_name, rows in buckets.items():
        write_parquet_atomic(rows, out_root / f"{table_name}{parquet_suffix}")

    bad_records = len(bad_rows)
    if bad_rows:
        q_path = QUARANTINE_DIR / xml_path.name.replace(ETL_CFG["xml_suffix"], "") / f"bad_records{parquet_suffix}"
        write_parquet_atomic(bad_rows, q_path)
        logger.warning("Extract quarantined invalid records | file=%s bad_records=%d path=%s", xml_path.name, bad_records, q_path)

    elapsed = time.perf_counter() - t0
    article_count = len(buckets["fact_publications"])
    delete_count = len(buckets[DELETE_TABLE])
    logger.info(
        "Extract done | file=%s articles=%d deletes=%d authors=%d meshes=%d keywords=%d max_date_revised=%s",
        xml_path.name,
        article_count,
        delete_count,
        len(buckets["bridge_pub_author"]),
        len(buckets["bridge_pub_mesh"]),
        len(buckets["bridge_pub_keyword"]),
        max_date_revised,
    )

    return {
        "file_name": xml_path.name,
        "output_dir": out_root,
        "article_count": article_count,
        "delete_count": delete_count,
        "bad_records": bad_records,
        "max_date_revised": max_date_revised,
        "elapsed_s": elapsed,
    }


def _extract_worker(xml_path: str) -> dict:
    path = Path(xml_path)
    md5 = compute_md5(path)
    res = extract_xml_to_parquet(path)
    res["md5_checksum"] = md5
    return res


def extract_parallel(paths: list[Path], max_workers: int | None = None) -> tuple[dict[str, dict], float]:
    """Extract multiple XML files in parallel; return ({file_name: result}, elapsed_s)."""
    t0 = time.perf_counter()
    results: dict[str, dict] = {}
    workers = min(max_workers or int(ETL_CFG["extract_workers"]), len(paths))

    if workers <= 1:
        for p in paths:
            results[p.name] = _extract_worker(str(p))
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(_extract_worker, str(p)): p for p in paths}
            for fut in as_completed(futures):
                p = futures[fut]
                results[p.name] = fut.result()

    return results, time.perf_counter() - t0


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("Usage: python -m engine.extract <path/to/pubmed*.xml.gz>")
    extract_xml_to_parquet(sys.argv[1])
