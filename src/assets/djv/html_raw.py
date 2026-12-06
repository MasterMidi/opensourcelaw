import hashlib
import os
import re
from pathlib import Path
from typing import Protocol

from dagster import (
    AssetExecutionContext,
    DataVersion,
    MaterializeResult,
    StaticPartitionsDefinition,
    asset,
)

from src.assets.retsinformation.documents_raw import REPO_ROOT
from src.djv import djv_version_from_html
from src.resources import S3ObjectStoreResource

# One partition per DJV edition. Add the next edition here when its HTML export is ready.
DJV_EDITIONS = ["2026-2"]
djv_edition_partitions = StaticPartitionsDefinition(DJV_EDITIONS)

# The export the DJV parser needs: the main documents (A.A ... I.A), the table of
# contents (section numbers -> oid), the abbreviation list and "Om Den juridiske vejledning".
# "Om Den juridiske vejledning" is optional; the other three kinds are required.
DJV_FILE_RE = re.compile(
    r"^([A-I]\.[A-Z] .+|Indholdsfortegnelse.*|Lovforkortelser mv|Om Den juridiske vejledning)\.html$"
)
MAIN_FILE_RE = re.compile(r"^[A-I]\.[A-Z] ")


class RawObjectWriter(Protocol):
    def put_file(self, key: str, path: Path, content_type: str) -> None: ...

    def put_json(self, key: str, value: object) -> None: ...


def djv_html_source_dir(edition: str) -> Path:
    root = Path(os.environ.get("OPENSOURCELAW_DJV_HTML_ROOT", REPO_ROOT / "data" / "djv_html"))
    return root / edition


def djv_raw_prefix(edition: str) -> str:
    return f"raw/djv_html/{edition}"


def upload_djv_html(
    edition: str, source_dir: Path, raw_object_store: RawObjectWriter, bucket: str
) -> dict[str, object]:
    """Upload one DJV HTML export to S3 and point `latest.json` at it.

    `latest.json` has the same shape as the Retsinformation raw pointer, so the
    parse step can restore the files the same way.
    """
    if not source_dir.is_dir():
        raise FileNotFoundError(f"DJV HTML folder for {edition} not found: {source_dir}")
    files: list[Path] = []
    skipped: list[str] = []
    for path in sorted(source_dir.glob("*.html")):
        if DJV_FILE_RE.match(path.name):
            files.append(path)
        else:
            skipped.append(path.name)
    names = [path.name for path in files]
    tocs = [n for n in names if n.startswith("Indholdsfortegnelse")]
    if len(tocs) != 1:
        raise ValueError(f"expected one Indholdsfortegnelse*.html in {source_dir}, found {tocs}")
    if "Lovforkortelser mv.html" not in names:
        raise ValueError(f"Lovforkortelser mv.html is missing in {source_dir}")
    if not any(MAIN_FILE_RE.match(n) for n in names):
        raise ValueError(f"no DJV main documents (A.A ... I.A) in {source_dir}")
    found = djv_version_from_html(source_dir)
    if found != edition:
        raise ValueError(f"{source_dir} holds DJV {found}, not partition {edition}")

    prefix = djv_raw_prefix(edition)
    objects = []
    for path in files:
        key = f"{prefix}/html/{path.name}"
        raw_object_store.put_file(key, path, "text/html; charset=utf-8")
        content = path.read_bytes()
        objects.append(
            {
                "key": key,
                "path": path.name,
                "sha256": hashlib.sha256(content).hexdigest(),
                "bytes": len(content),
            }
        )

    data_version = hashlib.sha256(
        "\n".join(f"{o['path']}:{o['sha256']}" for o in objects).encode()
    ).hexdigest()
    manifest_key = f"{prefix}/manifest.json"
    raw_object_store.put_json(
        manifest_key, {"edition": edition, "data_version": data_version, "files": objects}
    )
    latest_key = f"{prefix}/latest.json"
    raw_object_store.put_json(
        latest_key,
        {
            "bucket": bucket,
            "prefix": prefix,
            "data_version": data_version,
            "manifest_key": manifest_key,
            "objects": [{"key": o["key"], "path": o["path"]} for o in objects],
        },
    )
    return {
        "edition": edition,
        "file_count": len(objects),
        "total_bytes": sum(int(o["bytes"]) for o in objects),
        "raw_data_version": data_version,
        "raw_prefix": prefix,
        "raw_latest_key": latest_key,
        "raw_manifest_key": manifest_key,
        "skipped_files": skipped,
    }


@asset(group_name="djv", partitions_def=djv_edition_partitions)
def djv_html(
    context: AssetExecutionContext, raw_object_store: S3ObjectStoreResource
) -> MaterializeResult:
    """The DJV HTML export for one edition, copied from a local folder to the raw bucket.

    DJV has no download API: the export is saved by hand from info.skat.dk into
    `$OPENSOURCELAW_DJV_HTML_ROOT/<edition>/` (default `data/djv_html/<edition>/`).
    """
    edition = context.partition_key
    bucket = raw_object_store.resolved_bucket()
    raw_object_store.ensure_bucket()
    metadata = upload_djv_html(edition, djv_html_source_dir(edition), raw_object_store, bucket)
    context.log.info(f"Uploaded {metadata['file_count']} DJV {edition} files to S3")
    if metadata["skipped_files"]:
        context.log.warning(
            f"Skipped files that are not part of a DJV export: {metadata['skipped_files']}"
        )
    return MaterializeResult(
        data_version=DataVersion(str(metadata["raw_data_version"])),
        metadata=metadata | {"raw_bucket": bucket},
    )


