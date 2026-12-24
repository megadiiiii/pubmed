import gzip
import sys
from collections import Counter
from lxml import etree

file_path = sys.argv[1] if len(sys.argv) > 1 else "data/updatefiles/pubmed26n1334.xml.gz"

# Các thẻ chứa text có thể lồng inline tag (<i>, <sup>, <sub>, MathML...)
# -> lấy toàn bộ itertext() và không đi sâu vào thẻ con
TEXT_CONTAINERS = {
    "ArticleTitle",
    "VernacularTitle",
    "AbstractText",
    "Keyword",
    "Citation",
    "CoiStatement",
    "CopyrightInformation",
}

# Các thẻ có attribute quan trọng cần biết khi thiết kế schema
ATTR_TAGS = {
    "ArticleId",
    "ELocationID",
    "ISSN",
    "Identifier",
    "AbstractText",
    "DescriptorName",
    "QualifierName",
    "PublicationType",
    "PubMedPubDate",
    "ArticleDate",
}

path_counts = Counter()
attr_values = {}
sample_values = {}
total_articles = 0
total_deletes = 0


def clean_text(text: str) -> str:
    return " ".join(text.split())


def get_rel_path(elem, root_tag="PubmedArticle") -> str:
    parts = []
    curr = elem
    while curr is not None and curr.tag != root_tag:
        parts.append(curr.tag)
        curr = curr.getparent()
    return ".//" + "/".join(reversed(parts))


def walk(elem, seen_paths, attr_seen):
    tag = elem.tag
    if not isinstance(tag, str):
        return

    if tag in ATTR_TAGS and elem.attrib:
        rel_path = get_rel_path(elem)
        for k, v in elem.attrib.items():
            key = (rel_path, k)
            if key not in attr_values:
                attr_values[key] = Counter()
            attr_values[key][v] += 1

    if tag in TEXT_CONTAINERS:
        text = clean_text("".join(elem.itertext()))
        if text:
            rel_path = get_rel_path(elem)
            seen_paths.add(rel_path)
            if rel_path not in sample_values:
                sample_values[rel_path] = text[:60]
        return

    if len(elem) == 0:
        if elem.text and elem.text.strip():
            rel_path = get_rel_path(elem)
            seen_paths.add(rel_path)
            if rel_path not in sample_values:
                sample_values[rel_path] = clean_text(elem.text)[:60]
        return

    for child in elem:
        walk(child, seen_paths, attr_seen)


with gzip.open(file_path, "rb") as f:
    for _, elem in etree.iterparse(f, events=("end",), tag=("PubmedArticle", "DeleteCitation")):
        if elem.tag == "DeleteCitation":
            total_deletes += len(elem.findall("PMID"))
        else:
            total_articles += 1
            seen_in_article = set()
            walk(elem, seen_in_article, None)
            for p in seen_in_article:
                path_counts[p] += 1

        elem.clear()
        while elem.getprevious() is not None:
            del elem.getparent()[0]

print(f"File: {file_path}")
print(f"Tổng số PubmedArticle: {total_articles}")
print(f"Tổng số DeleteCitation PMID: {total_deletes}\n")

print("=== CÁC THẺ DỮ LIỆU (>= 1% số bài) ===")
for path, cnt in path_counts.most_common():
    pct = (cnt / total_articles) * 100
    if pct < 1.0:
        continue
    print(f"{pct:5.1f}% | {path:<72} | VD: {sample_values[path]}")

print("\n=== ATTRIBUTE QUAN TRỌNG ===")
for (path, attr), counter in sorted(attr_values.items()):
    top_vals = ", ".join(f"{k}({v})" for k, v in counter.most_common(5))
    print(f"{path} [@{attr}] -> {top_vals}")