import contextlib
import json
import os
import re
import sqlite3
from collections import Counter
from pathlib import Path
from typing import Any

from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetExecutionContext,
    MaterializeResult,
    asset,
)

from src.assets.djv.html_raw import djv_edition_partitions
from src.assets.djv.parsed import djv_parsed, djv_parsed_dir
from src.assets.retsinformation.documents_raw import REPO_ROOT
from src.assets.retsinformation.documents_sqlite import retsinfo_documents_sqlite

ELI_DOC_ID_RE = re.compile(r"^[a-z]+/\d{4}/\d+$")
ANCHOR_PARAGRAPH_RE = re.compile(r"^P(\d+)([A-Za-z]?)$", re.I)
SINGLE_NUMBER_RE = re.compile(r"^\d+$")

# Share of DJV's ELI links (weighted by count) whose document must exist in the
# Retsinformation database. A partial Retsinformation run (the default caps it at
# 25 documents) falls far below this; the check only warns.
DOCUMENT_COVERAGE_TARGET = 0.95

MATCH_LEVELS = ("stk", "paragraf", "dokument", "dokument_mangler", "ikke_eli")

LINK_COLUMNS = [
    "djv_version",
    "afsnit",
    "omraade",
    "afsnit_titel",
    "lov",
    "paragraf",
    "stk",
    "doc_id",
    "anker",
    "linktekst",
    "url",
    "n",
    "eli_uri",
    "eli_fragment",
    "match_level",
    "retsinfo_payload_id",
    "retsinfo_unit_id",
]


def eli_target(ref: dict[str, Any]) -> tuple[str | None, str | None, str | None]:
    """DJV link -> (eli_uri, paragraph fragment, stk fragment) in Retsinformation's format.

    The link's anchor (`#P69`) decides the paragraph, because it is where the link
    points in that document. The link text can name another law (for example the
    act an amending law changes), so it is only used to add `stk` when it names the
    same paragraph as the anchor.
    """
    doc_id = ref.get("doc_id") or ""
    if not ELI_DOC_ID_RE.match(doc_id):
        return None, None, None
    eli_uri = f"/eli/{doc_id}"
    match = ANCHOR_PARAGRAPH_RE.match(ref.get("anker") or "")
    if not match:
        return eli_uri, None, None
    paragraph = match.group(1) + match.group(2).upper()
    paragraph_fragment = f"/par/{paragraph}"
    text_paragraph = re.sub(r"\s+", "", ref.get("paragraf") or "").upper()
    stk = (ref.get("stk") or "").strip()
    if text_paragraph == paragraph and SINGLE_NUMBER_RE.match(stk):
        return eli_uri, paragraph_fragment, f"{paragraph_fragment}/stk/{stk}"
    return eli_uri, paragraph_fragment, None


def build_law_links(refs_path: Path, retsinfo_db: Path, db_path: Path) -> dict[str, Any]:
    """Match DJV's Retsinformation links against the parsed Retsinformation units.

    Writes table `law_links` (one row per DJV law reference) into `db_path` and
    returns counts and coverage shares weighted by link count.
    """
    tmp_path = db_path.with_suffix(db_path.suffix + ".tmp")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path.unlink(missing_ok=True)

    levels: Counter[str] = Counter()
    rows = 0
    with (
        contextlib.closing(
            sqlite3.connect(f"file:{retsinfo_db}?mode=ro", uri=True)
        ) as retsinfo,
        contextlib.closing(sqlite3.connect(tmp_path)) as out,
    ):
        payload_by_eli = dict(
            retsinfo.execute(
                "SELECT eli_uri, MIN(payload_id) FROM documents"
                " WHERE eli_uri IS NOT NULL GROUP BY eli_uri"
            ).fetchall()
        )
        unit_cache: dict[tuple[str, str], str | None] = {}

        def unit_id(payload_id: str, fragment: str | None) -> str | None:
            if fragment is None:
                return None
            key = (payload_id, fragment)
            if key not in unit_cache:
                found = retsinfo.execute(
                    "SELECT unit_id FROM units WHERE payload_id = ? AND eli_fragment = ?"
                    " ORDER BY sort_order LIMIT 1",
                    key,
                ).fetchone()
                unit_cache[key] = found[0] if found else None
            return unit_cache[key]

        out.execute(
            "CREATE TABLE law_links ("
            + ", ".join(
                f"{c} INTEGER" if c == "n" else f"{c} TEXT" for c in LINK_COLUMNS
            )
            + ")"
        )
        out.execute("CREATE INDEX law_links_section_idx ON law_links (afsnit)")
        out.execute("CREATE INDEX law_links_target_idx ON law_links (eli_uri, eli_fragment)")

        for ref in _read_jsonl(refs_path):
            eli_uri, paragraph_fragment, stk_fragment = eli_target(ref)
            payload_id = payload_by_eli.get(eli_uri) if eli_uri else None
            fragment, unit, level = None, None, "ikke_eli"
            if eli_uri and payload_id is None:
                fragment, level = stk_fragment or paragraph_fragment, "dokument_mangler"
            elif payload_id is not None:
                level = "dokument"
                for candidate, candidate_level in (
                    (stk_fragment, "stk"),
                    (paragraph_fragment, "paragraf"),
                ):
                    found = unit_id(payload_id, candidate)
                    if found:
                        fragment, unit, level = candidate, found, candidate_level
                        break
                else:
                    fragment = stk_fragment or paragraph_fragment

            row = ref | {
                "eli_uri": eli_uri,
                "eli_fragment": fragment,
                "match_level": level,
                "retsinfo_payload_id": payload_id,
                "retsinfo_unit_id": unit,
            }
            out.execute(
                f"INSERT INTO law_links ({', '.join(LINK_COLUMNS)})"
                f" VALUES ({', '.join('?' for _ in LINK_COLUMNS)})",
                [row.get(c) for c in LINK_COLUMNS],
            )
            levels[level] += int(ref.get("n") or 1)
            rows += 1
        out.commit()

    tmp_path.replace(db_path)
    eli_links = sum(levels[level] for level in MATCH_LEVELS if level != "ikke_eli")
    found_documents = levels["stk"] + levels["paragraf"] + levels["dokument"]
    return {
        "law_reference_count": rows,
        **{f"links_{level}": levels[level] for level in MATCH_LEVELS},
        "eli_link_count": eli_links,
        "document_coverage": round(found_documents / eli_links, 4) if eli_links else 0.0,
        "paragraph_coverage": (
            round((levels["stk"] + levels["paragraf"]) / found_documents, 4)
            if found_documents
            else 0.0
        ),
    }


def _read_jsonl(path: Path):
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                yield json.loads(line)


@asset(
    group_name="djv",
    partitions_def=djv_edition_partitions,
    deps=[djv_parsed, retsinfo_documents_sqlite],
    check_specs=[AssetCheckSpec("retsinfo_document_coverage", asset="djv_law_links")],
)
def djv_law_links(context: AssetExecutionContext) -> MaterializeResult:
    """DJV's links to Retsinformation, matched to Retsinformation documents and units by ELI."""
    edition = context.partition_key
    ingest_root = Path(
        os.environ.get("OPENSOURCELAW_INGEST_ROOT", REPO_ROOT / "data" / "ingest")
    )
    parsed_dir = djv_parsed_dir(edition)
    metadata = build_law_links(
        parsed_dir / "law_references.jsonl",
        ingest_root / "parsed" / "retsinformation_documents.sqlite",
        parsed_dir / "law_links.sqlite",
    )
    coverage = metadata["document_coverage"]
    context.log.info(
        f"DJV {edition}: {coverage:.1%} of ELI links resolve to a Retsinformation document"
    )
    return MaterializeResult(
        metadata=metadata,
        check_results=[
            AssetCheckResult(
                check_name="retsinfo_document_coverage",
                passed=coverage >= DOCUMENT_COVERAGE_TARGET,
                severity=AssetCheckSeverity.WARN,
                metadata={
                    "document_coverage": coverage,
                    "target": DOCUMENT_COVERAGE_TARGET,
                    "links_dokument_mangler": metadata["links_dokument_mangler"],
                },
            )
        ],
    )
