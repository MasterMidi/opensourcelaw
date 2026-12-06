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

from src.assets.djv.html_raw import DJV_FILE_RE, djv_edition_partitions, djv_html, djv_raw_prefix
from src.assets.retsinformation.documents_raw import REPO_ROOT
from src.djv import chunk, djv_version_from_html, lawrefs, parse
from src.resources import S3ObjectStoreResource

PARSER_WARNING_SAMPLE = 20


class RawObjectReader(Protocol):
    def get_json(self, key: str) -> object: ...

    def get_object(self, key: str) -> bytes: ...


def djv_ingest_root() -> Path:
    return Path(os.environ.get("OPENSOURCELAW_INGEST_ROOT", REPO_ROOT / "data" / "ingest"))


def djv_parsed_dir(edition: str) -> Path:
    return djv_ingest_root() / "parsed" / "djv" / edition


def download_latest_djv_html(
    edition: str, raw_object_store: RawObjectReader, target_dir: Path
) -> dict[str, Any]:
    latest_key = f"{djv_raw_prefix(edition)}/latest.json"
    latest = raw_object_store.get_json(latest_key)
    objects = latest.get("objects") if isinstance(latest, dict) else None
    if not isinstance(latest, dict) or not isinstance(objects, list) or not objects:
        raise ValueError(f"raw S3 pointer is invalid or lists no files: {latest_key}")

    target_dir.mkdir(parents=True, exist_ok=True)
    seen: set[str] = set()
    for item in objects:
        key = item.get("key") if isinstance(item, dict) else None
        name = item.get("path") if isinstance(item, dict) else None
        if (
            not isinstance(key, str)
            or not isinstance(name, str)
            or not DJV_FILE_RE.match(name)
            or "/" in name
            or name in seen
        ):
            raise ValueError(f"raw S3 pointer object entry is invalid: {latest_key}: {item!r}")
        seen.add(name)
        (target_dir / name).write_bytes(raw_object_store.get_object(key))
    return latest


def build_djv_outputs(html_dir: Path, output_dir: Path, expected_edition: str) -> dict[str, Any]:
    """Run the DJV parser, chunker and law-reference journal on one HTML export.

    Everything is built in a temporary sibling directory. The previous output is
    kept until the new one is complete, and restored if the swap fails.

    - `djv.sqlite`: sections, refs, documents, law_abbr and sections_fts (see src/djv/parse.py).
    - `chunks.jsonl`: search chunks with stable ids (see src/djv/chunk.py).
    - `law_references.jsonl`: one row per (section, URL, link text) with count `n`
      (see src/djv/lawrefs.py).
    - `parser_warnings.txt` and `build.log`: the parser's warnings and the tools' output.
    """
    edition = djv_version_from_html(html_dir)
    if edition != expected_edition:
        raise ValueError(f"{html_dir} holds DJV {edition}, not {expected_edition}")

    output_dir.parent.mkdir(parents=True, exist_ok=True)
    tmp_dir = Path(tempfile.mkdtemp(prefix=f".{output_dir.name}-new-", dir=output_dir.parent))
    log = io.StringIO()
    try:
        try:
            with contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
                warnings = parse.main(
                    ["--src", str(html_dir), "--db", str(tmp_dir / "djv.sqlite"), "--no-html"]
                )
                chunk.main(html_dir, tmp_dir / "chunks.jsonl")
                refs = list(lawrefs.extract(html_dir, edition))
        except (Exception, SystemExit) as exc:
            # chunk.main stops with SystemExit on a duplicate chunk id; keep the tools' output.
            raise RuntimeError(
                f"DJV {edition} build failed: {exc!r}\nTool output (tail):\n{log.getvalue()[-4000:]}"
            ) from exc

        with (tmp_dir / "law_references.jsonl").open("w", encoding="utf-8") as fh:
            for row in refs:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
        (tmp_dir / "parser_warnings.txt").write_text("\n".join(warnings), encoding="utf-8")
        (tmp_dir / "build.log").write_text(log.getvalue(), encoding="utf-8")

        with contextlib.closing(sqlite3.connect(tmp_dir / "djv.sqlite")) as conn:
            section_count = conn.execute("SELECT COUNT(*) FROM sections").fetchone()[0]
            ref_count = conn.execute("SELECT COUNT(*) FROM refs").fetchone()[0]
        with (tmp_dir / "chunks.jsonl").open(encoding="utf-8") as fh:
            chunk_count = sum(1 for line in fh if line.strip())
        if not (section_count and chunk_count and refs):
            raise ValueError(
                f"DJV {edition} build is empty: {section_count} sections, "
                f"{chunk_count} chunks, {len(refs)} law references"
            )
        _swap_in(tmp_dir, output_dir)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    return {
        "edition": edition,
        "section_count": section_count,
        "ref_count": ref_count,
        "chunk_count": chunk_count,
        "law_reference_count": len(refs),
        "law_link_count": sum(r["n"] for r in refs),
        "parser_warning_count": len(warnings),
        "parser_warnings_sample": warnings[:PARSER_WARNING_SAMPLE],
    }


def _swap_in(new_dir: Path, output_dir: Path) -> None:
    old_dir = output_dir.with_name(f".{output_dir.name}-old")
    shutil.rmtree(old_dir, ignore_errors=True)
    if output_dir.exists():
        output_dir.replace(old_dir)
    try:
        new_dir.replace(output_dir)
    except BaseException:
        if old_dir.exists():
            old_dir.replace(output_dir)
        raise
    shutil.rmtree(old_dir, ignore_errors=True)


@asset(group_name="djv", partitions_def=djv_edition_partitions, deps=[djv_html])
def djv_parsed(
    context: AssetExecutionContext, raw_object_store: S3ObjectStoreResource
) -> MaterializeResult:
    """DJV sections, chunks and law references for one edition, built from the raw HTML."""
    edition = context.partition_key
    with tempfile.TemporaryDirectory(prefix="opensourcelaw-djv-raw-") as temp_dir:
        latest = download_latest_djv_html(edition, raw_object_store, Path(temp_dir))
        metadata = build_djv_outputs(Path(temp_dir), djv_parsed_dir(edition), edition)

    if metadata["parser_warning_count"]:
        context.log.warning(
            f"DJV {edition}: {metadata['parser_warning_count']} parser warnings, first ones: "
            + "; ".join(metadata["parser_warnings_sample"])
        )
    return MaterializeResult(metadata=metadata | {"raw_data_version": latest.get("data_version")})
