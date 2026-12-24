"""Pure PubMed XML -> dict parsers driven by config/mapping.yaml.

No file I/O, database logic, or hardcoded XPaths/rules.
"""

import re
from datetime import date

from config.settings import MAPPING
from utils.helpers import (
    clean_text,
    make_author_key,
    normalize_orcid,
    parse_int,
    parse_month,
    sha256_short,
)

RULES = MAPPING["rules"]
YEAR_MIN = RULES["year_min"]
YEAR_MAX = RULES["year_max"]
YEAR_REGEX = re.compile(RULES["year_regex"])


def get_text(parent, xpath: str, rich: bool = False) -> str | None:
    elem = parent.find(xpath)
    if elem is None:
        return None
    raw = "".join(elem.itertext()) if rich else elem.text
    return clean_text(raw)


def parse_date_block(parent, spec: dict) -> tuple[int | None, date | None]:
    """Return (date_key YYYYMMDD, full_date or None)."""
    year = parse_int(get_text(parent, spec["year"]))
    if year is None and "fallback_year" in spec:
        medline_date = get_text(parent, spec["fallback_year"])
        if medline_date:
            match = YEAR_REGEX.search(medline_date)
            if match:
                year = int(match.group(1))
    if year is None or not (YEAR_MIN <= year <= YEAR_MAX):
        return None, None

    month = parse_month(get_text(parent, spec["month"]))
    day = parse_int(get_text(parent, spec["day"]))
    if day is not None and not (1 <= day <= 31):
        day = None

    date_key = year * 10000 + (month or 1) * 100 + (day or 1)
    full_date = None
    if month and day:
        try:
            full_date = date(year, month, day)
        except ValueError:
            full_date = None
    return date_key, full_date


def extract_mapped_fields(elem, fields: dict, rich_fields: set[str] | None = None) -> dict:
    """Extract {column: value} for any YAML field mapping."""
    rich = rich_fields or set()
    return {col: get_text(elem, xpath, rich=(col in rich)) for col, xpath in fields.items()}


def extract_attr_map(elem, spec: dict) -> dict:
    """Extract {target_col: text} matching an attribute value map from YAML."""
    values = {target: None for target in spec["map"].values()}
    for child in elem.findall(spec["xpath"]):
        target = spec["map"].get(child.get(spec["attr"]))
        if target and values[target] is None:
            values[target] = clean_text(child.text)
    return values


def parse_fact(elem, pmid: int, source_file: str) -> dict:
    cfg = MAPPING["fact_publications"]
    row = {"pmid": pmid, "source_file": source_file}
    row.update(extract_mapped_fields(elem, cfg["fields"], set(cfg.get("rich_fields", []))))
    row.update(extract_attr_map(elem, cfg["article_ids"]))

    pub_date_key, _ = parse_date_block(elem, cfg["dates"]["pub_date"])
    revised_date_key, date_revised = parse_date_block(elem, cfg["dates"]["date_revised"])
    completed_date_key, _ = parse_date_block(elem, cfg["dates"]["date_completed"])
    row.update({
        "pub_date_key": pub_date_key,
        "revised_date_key": revised_date_key,
        "completed_date_key": completed_date_key,
        "date_revised": date_revised,
    })
    return row


def parse_texts(elem, pmid: int) -> dict | None:
    cfg = MAPPING["publication_texts"]
    parts = []
    for abs_el in elem.findall(cfg["abstract_xpath"]):
        txt = clean_text("".join(abs_el.itertext()))
        if not txt:
            continue
        label = clean_text(abs_el.get(cfg["abstract_label_attr"]))
        parts.append(f"{label}: {txt}" if label else txt)

    abstract = RULES["abstract_separator"].join(parts) if parts else None
    coi = get_text(elem, cfg["coi_statement"], rich=True)
    if not abstract and not coi:
        return None
    return {
        "pmid": pmid,
        "abstract": abstract,
        "coi_statement": coi,
        "row_hash": sha256_short([abstract or "", coi or ""]),
    }


def parse_journal(elem) -> dict | None:
    cfg = MAPPING["dim_journal"]
    row = extract_mapped_fields(elem, cfg["fields"])
    if not row.get(cfg["pk"]):
        return None
    row.update(extract_attr_map(elem, cfg["issn"]))
    row["title"] = next((row.get(k) for k in cfg["title_fallback"] if row.get(k)), None)
    return row


def parse_authors(elem, pmid: int) -> tuple[list[dict], list[dict]]:
    cfg = MAPPING["authors"]
    authors, bridges = [], []
    for idx, auth_el in enumerate(elem.findall(cfg["item_xpath"]), start=1):
        field_vals = {name: get_text(auth_el, xpath) for name, xpath in cfg["fields"].items()}

        orcid = None
        for id_el in auth_el.findall(cfg["orcid"]["xpath"]):
            if id_el.get(cfg["orcid"]["attr"]) == cfg["orcid"]["value"]:
                orcid = normalize_orcid(clean_text(id_el.text))
                break

        if not any(list(field_vals.values()) + [orcid]):
            continue

        author_key = make_author_key(
            orcid,
            field_vals.get("last_name"),
            field_vals.get("fore_name"),
            field_vals.get("initials"),
            field_vals.get("collective_name"),
        )
        affs = [clean_text("".join(el.itertext())) for el in auth_el.findall(cfg["affiliation_xpath"])]
        affiliation = RULES["affiliation_separator"].join(a for a in affs if a) or None

        author_row = {"author_key": author_key, "orcid": orcid}
        author_row.update(field_vals)
        authors.append(author_row)
        bridges.append({
            "pmid": pmid,
            "author_key": author_key,
            "author_order": idx,
            "affiliation": affiliation,
        })
    return authors, bridges


def parse_mesh(elem, pmid: int) -> tuple[list[dict], list[dict]]:
    cfg = MAPPING["mesh_headings"]
    major_val = RULES["major_flag_value"]
    empty_q = RULES["empty_qualifier_ui"]
    meshes, bridges = [], []

    for mh_el in elem.findall(cfg["item_xpath"]):
        desc_el = mh_el.find(cfg["descriptor"]["xpath"])
        if desc_el is None:
            continue
        desc_ui = clean_text(desc_el.get(cfg["descriptor"]["ui_attr"]))
        desc_name = clean_text(desc_el.text)
        if not desc_ui or not desc_name:
            continue
        desc_major = desc_el.get(cfg["descriptor"]["major_attr"]) == major_val
        meshes.append({"descriptor_ui": desc_ui, "descriptor_name": desc_name})

        qualifiers = mh_el.findall(cfg["qualifier"]["xpath"])
        if not qualifiers:
            bridges.append({
                "pmid": pmid,
                "descriptor_ui": desc_ui,
                "qualifier_ui": empty_q,
                "qualifier_name": None,
                "is_major_topic": desc_major,
            })
        else:
            for q_el in qualifiers:
                q_ui = clean_text(q_el.get(cfg["qualifier"]["ui_attr"])) or empty_q
                q_name = clean_text(q_el.text)
                q_major = q_el.get(cfg["qualifier"]["major_attr"]) == major_val
                bridges.append({
                    "pmid": pmid,
                    "descriptor_ui": desc_ui,
                    "qualifier_ui": q_ui,
                    "qualifier_name": q_name,
                    "is_major_topic": desc_major or q_major,
                })
    return meshes, bridges


def parse_pub_types(elem, pmid: int) -> tuple[list[dict], list[dict]]:
    cfg = MAPPING["pub_types"]
    pub_types, bridges = [], []
    for pt_el in elem.findall(cfg["item_xpath"]):
        pt_ui = clean_text(pt_el.get(cfg["ui_attr"]))
        pt_name = clean_text(pt_el.text)
        if not pt_ui or not pt_name:
            continue
        pub_types.append({"pub_type_ui": pt_ui, "pub_type": pt_name})
        bridges.append({"pmid": pmid, "pub_type_ui": pt_ui})
    return pub_types, bridges


def parse_keywords(elem, pmid: int) -> tuple[list[dict], list[dict]]:
    keywords, bridges = [], []
    for kw_el in elem.findall(MAPPING["keywords"]["item_xpath"]):
        kw = clean_text("".join(kw_el.itertext()))
        if not kw:
            continue
        kw_key = sha256_short([kw])
        keywords.append({"keyword_key": kw_key, "keyword": kw})
        bridges.append({"pmid": pmid, "keyword_key": kw_key})
    return keywords, bridges


def parse_article(elem, source_file: str) -> dict | None:
    """Parse one <PubmedArticle> element into normalized table dicts."""
    pmid = parse_int(get_text(elem, MAPPING["fact_publications"]["pmid"]))
    if pmid is None or pmid <= 0:
        return None

    authors, bridge_authors = parse_authors(elem, pmid)
    meshes, bridge_meshes = parse_mesh(elem, pmid)
    pub_types, bridge_pub_types = parse_pub_types(elem, pmid)
    keywords, bridge_keywords = parse_keywords(elem, pmid)

    return {
        "fact_publications": parse_fact(elem, pmid, source_file),
        "publication_texts": parse_texts(elem, pmid),
        "dim_journal": parse_journal(elem),
        "dim_author": authors,
        "bridge_pub_author": bridge_authors,
        "dim_mesh": meshes,
        "bridge_pub_mesh": bridge_meshes,
        "dim_pub_type": pub_types,
        "bridge_pub_type": bridge_pub_types,
        "dim_keyword": keywords,
        "bridge_pub_keyword": bridge_keywords,
    }
