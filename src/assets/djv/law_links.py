import contextlib
import json
import re
import sqlite3
from collections import Counter
from collections.abc import Iterator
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
from src.assets.djv.parsed import djv_ingest_root, djv_parsed, djv_parsed_dir
from src.assets.retsinformation.documents_sqlite import retsinfo_documents_sqlite

ELI_DOC_ID_RE = re.compile(r"^[a-z]+/\d{4}/\d+$")
ANCHOR_PARAGRAPH_RE = re.compile(r"^P(\d+)([A-Za-z]?)$", re.I)
SINGLE_NUMBER_RE = re.compile(r"^\d+$")

# Share of DJV's ELI links (weighted by count) whose document must exist in the
# Retsinformation database. A capped Retsinformation run (see README) falls far
# below this, so the check only warns; `retsinfo_document_count` in the metadata
# tells a partial run from a broken match.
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


def djv_law_links_dir(edition: str) -> Path:
    # Separate from djv_parsed's folder, which is replaced on every rebuild.
    return djv_ingest_root() / "parsed" / "djv_law_links" / edition


def eli_target(ref: dict[str, Any]) -> tuple[str | None, str | None, str | None]:
    """DJV link -> (eli_uri, paragraph fragment, stk fragment) in Retsinformation's format.

    `eli_uri` is None for links without an ELI address (old ACCN and form links);
    their fragments are still returned, so an ACCN link can be matched through
    Retsinformation's accession number.

    The link's anchor (`#P69`) decides the paragraph, because it is where the link
    points in that document. The link text can name another law (for example the
    act an amending law changes), so it is only used to add `stk` when it names the
    same paragraph as the anchor.
    """
    doc_id = ref.get("doc_id") or ""
    eli_uri = f"/eli/{doc_id}" if ELI_DOC_ID_RE.match(doc_id) else None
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
    if not retsinfo_db.is_file():
        raise FileNotFoundError(
            f"Retsinformation database not found: {retsinfo_db}. "
            "Materialize retsinfo_documents_sqlite first."
        )
    tmp_path = db_path.with_suffix(db_path.suffix + ".tmp")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path.unlink(missing_ok=True)

    levels: Counter[str] = Counter()
    non_eli_kinds: Counter[str] = Counter()
    rows = 0
    with (
        contextlib.closing(
            sqlite3.connect(retsinfo_db.resolve().as_uri() + "?mode=ro", uri=True)
        ) as retsinfo,
        contextlib.closing(sqlite3.connect(tmp_path)) as out,
    ):
        tables = {r[0] for r in retsinfo.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if missing := {"documents", "units"} - tables:
            raise ValueError(f"{retsinfo_db} lacks tables {sorted(missing)}")
        retsinfo_document_count = retsinfo.execute("SELECT COUNT(*) FROM documents").fetchone()[0]
        payload_by_eli = dict(
            retsinfo.execute(
                "SELECT eli_uri, MIN(payload_id) FROM documents"
                " WHERE eli_uri IS NOT NULL GROUP BY eli_uri"
            ).fetchall()
        )
        eli_by_accession = dict(
            retsinfo.execute(
                "SELECT accession_number, MIN(eli_uri) FROM documents"
                " WHERE accession_number IS NOT NULL AND eli_uri IS NOT NULL"
                " GROUP BY accession_number"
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
            + ", ".join(f"{c} INTEGER" if c == "n" else f"{c} TEXT" for c in LINK_COLUMNS)
            + ")"
        )
        out.execute("CREATE INDEX law_links_section_idx ON law_links (afsnit)")
        out.execute("CREATE INDEX law_links_target_idx ON law_links (eli_uri, eli_fragment)")

        for ref in _read_jsonl(refs_path):
            eli_uri, paragraph_fragment, stk_fragment = eli_target(ref)
            doc_id = ref.get("doc_id") or ""
            if eli_uri is None and doc_id.startswith("accn/"):
                eli_uri = eli_by_accession.get(doc_id.removeprefix("accn/"))
            payload_id = payload_by_eli.get(eli_uri) if eli_uri else None
            unit = None
            if not eli_uri:
                fragment, level = None, "ikke_eli"
            elif payload_id is None:
                fragment, level = stk_fragment or paragraph_fragment, "dokument_mangler"
            else:
                # Use the most precise unit that exists; else keep the document-level match.
                fragment, level = stk_fragment or paragraph_fragment, "dokument"
                for candidate, candidate_level in (
                    (stk_fragment, "stk"),
                    (paragraph_fragment, "paragraf"),
                ):
                    found = unit_id(payload_id, candidate)
                    if found:
                        fragment, unit, level = candidate, found, candidate_level
                        break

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
            links = int(ref.get("n") or 1)
            levels[level] += links
            if level == "ikke_eli":
                non_eli_kinds[doc_id.split("/")[0] or "uden_doc_id"] += links
            rows += 1
        out.commit()

    eli_links = sum(levels[level] for level in MATCH_LEVELS if level != "ikke_eli")
    if rows == 0 or eli_links == 0:
        tmp_path.unlink(missing_ok=True)
        raise ValueError(f"{refs_path} has no DJV ELI links ({rows} references): check djv_parsed")
    tmp_path.replace(db_path)
    found_documents = levels["stk"] + levels["paragraf"] + levels["dokument"]
    return {
        "law_reference_count": rows,
        **{f"links_{level}": levels[level] for level in MATCH_LEVELS},
        "links_ikke_eli_by_kind": dict(non_eli_kinds),
        "eli_link_count": eli_links,
        "retsinfo_document_count": retsinfo_document_count,
        "document_coverage": round(found_documents / eli_links, 4),
        "paragraph_coverage": (
            round((levels["stk"] + levels["paragraf"]) / found_documents, 4)
            if found_documents
            else 0.0
        ),
    }


def _read_jsonl(path: Path) -> Iterator[dict[str, Any]]:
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
    metadata = build_law_links(
        djv_parsed_dir(edition) / "law_references.jsonl",
        djv_ingest_root() / "parsed" / "retsinformation_documents.sqlite",
        djv_law_links_dir(edition) / "law_links.sqlite",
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
                    "retsinfo_document_count": metadata["retsinfo_document_count"],
                },
            )
        ],
    )
