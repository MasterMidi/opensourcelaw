import contextlib
import io
import json
import os
import shutil
import sqlite3
import tempfile
from pathlib import Path
from typing import Any, Protocol

from dagster import AssetExecutionContext, MaterializeResult, asset

from src.assets.djv.html_raw import djv_edition_partitions, djv_html, djv_raw_prefix
from src.assets.retsinformation.documents_raw import REPO_ROOT
from src.djv import chunk, lawrefs, parse
from src.resources import S3ObjectStoreResource


class RawObjectReader(Protocol):
    def get_json(self, key: str) -> object: ...

    def get_object(self, key: str) -> bytes: ...


def djv_parsed_dir(edition: str) -> Path:
    ingest_root = Path(
        os.environ.get("OPENSOURCELAW_INGEST_ROOT", REPO_ROOT / "data" / "ingest")
    )
    return ingest_root / "parsed" / "djv" / edition


def download_latest_djv_html(
    edition: str, raw_object_store: RawObjectReader, target_dir: Path
) -> dict[str, Any]:
    latest_key = f"{djv_raw_prefix(edition)}/latest.json"
    latest = raw_object_store.get_json(latest_key)
    if not isinstance(latest, dict) or not isinstance(latest.get("objects"), list):
        raise ValueError(f"raw S3 pointer is invalid: {latest_key}")

    target_dir.mkdir(parents=True, exist_ok=True)
    for item in latest["objects"]:
        key = item.get("key") if isinstance(item, dict) else None
        name = item.get("path") if isinstance(item, dict) else None
        if not isinstance(key, str) or not isinstance(name, str) or "/" in name:
            raise ValueError(f"raw S3 pointer object entry is invalid: {latest_key}")
        (target_dir / name).write_bytes(raw_object_store.get_object(key))
    return latest


def build_djv_outputs(html_dir: Path, output_dir: Path) -> dict[str, Any]:
    """Run the DJV parser, chunker and law-reference journal on one HTML export.

    Writes into a temporary sibling directory and swaps it in at the end, so a
    failed run never leaves half an edition behind.

    - `djv.sqlite`: sections, refs, documents, law_abbr and sections_fts (see src/djv/parse.py).
    - `chunks.jsonl`: search chunks with stable ids (see src/djv/chunk.py).
    - `law_references.jsonl`: one row per (section, Retsinformation link), see src/djv/lawrefs.py.
    """
    edition = lawrefs.djv_version_from_html(html_dir)
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    tmp_dir = Path(tempfile.mkdtemp(prefix=f".{output_dir.name}-", dir=output_dir.parent))
    try:
        log = io.StringIO()
        with contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
            warnings = parse.main(
                ["--src", str(html_dir), "--db", str(tmp_dir / "djv.sqlite"), "--no-html"]
            )
            chunk.main(html_dir, tmp_dir / "chunks.jsonl")
            refs = list(lawrefs.extract(html_dir, edition))

        with (tmp_dir / "law_references.jsonl").open("w", encoding="utf-8") as fh:
            for row in refs:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")

        with contextlib.closing(sqlite3.connect(tmp_dir / "djv.sqlite")) as conn:
            section_count = conn.execute("SELECT COUNT(*) FROM sections").fetchone()[0]
            ref_count = conn.execute("SELECT COUNT(*) FROM refs").fetchone()[0]
        with (tmp_dir / "chunks.jsonl").open(encoding="utf-8") as fh:
            chunk_count = sum(1 for line in fh if line.strip())

        if output_dir.exists():
            shutil.rmtree(output_dir)
        tmp_dir.replace(output_dir)
    except BaseException:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        raise

    return {
        "edition": edition,
        "section_count": section_count,
        "ref_count": ref_count,
        "chunk_count": chunk_count,
        "law_reference_count": len(refs),
        "law_link_count": sum(r["n"] for r in refs),
        "parser_warning_count": len(warnings),
        "parser_log": log.getvalue()[-4000:],
    }


@asset(group_name="djv", partitions_def=djv_edition_partitions, deps=[djv_html])
def djv_parsed(
    context: AssetExecutionContext, raw_object_store: S3ObjectStoreResource
) -> MaterializeResult:
    """DJV sections, chunks and law references for one edition, built from the raw HTML."""
    edition = context.partition_key
    output_dir = djv_parsed_dir(edition)
    with tempfile.TemporaryDirectory(prefix="opensourcelaw-djv-raw-") as temp_dir:
        latest = download_latest_djv_html(edition, raw_object_store, Path(temp_dir))
        metadata = build_djv_outputs(Path(temp_dir), output_dir)

    if metadata["edition"] != edition:
        raise ValueError(f"raw HTML holds DJV {metadata['edition']}, not partition {edition}")
    context.log.info(metadata.pop("parser_log"))
    return MaterializeResult(metadata=metadata | {"raw_data_version": latest.get("data_version")})
