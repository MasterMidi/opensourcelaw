import json
import sqlite3

import pytest

from src.assets.djv import parsed
from src.assets.djv.html_raw import upload_djv_html
from src.assets.djv.law_links import build_law_links, eli_target
from src.assets.djv.parsed import build_djv_outputs, download_latest_djv_html
from src.assets.retsinformation.documents_sqlite import build_retsinfo_sqlite

TOC = """<html><body><table class="index"><tbody>
<tr><td><a href="#i100">C.X Testområde</a></td></tr>
<tr><td><a href="#i101">C.X.1 Regel om test</a></td></tr>
</tbody></table></body></html>"""

ABBREVIATIONS = """<html><body><table><tbody>
<tr><td>KSL</td><td>Kildeskatteloven</td></tr>
</tbody></table></body></html>"""

MAIN = """<html><body>
<div class="captionText captionText1">C.X Testområde</div>
<p>Indledning til testområdet.</p>
<div class="captionText captionText2">C.X.1 Regel om test</div>
<p>Efter <a href="https://www.retsinformation.dk/eli/lta/2024/460#P69">KSL § 69, stk. 2</a>
skal der betales. Se også <a href="https://www.retsinformation.dk/eli/lta/2024/460#P70">KSL § 70</a>,
<a href="https://www.retsinformation.dk/eli/lta/2023/1">lov nr. 1 af 2023</a> og
<a href="https://www.retsinformation.dk/Forms/R0710.aspx?id=12345#P3">en gammel lov</a>.</p>
</body></html>"""


@pytest.fixture
def djv_export(tmp_path):
    html_dir = tmp_path / "html"
    html_dir.mkdir()
    (html_dir / "IndholdsfortegnelseDen juridiske vejledning 2026-2.html").write_text(
        TOC, encoding="utf-8"
    )
    (html_dir / "Lovforkortelser mv.html").write_text(ABBREVIATIONS, encoding="utf-8")
    (html_dir / "C.X Testområde.html").write_text(MAIN, encoding="utf-8")
    (html_dir / "notes.html").write_text("<html></html>", encoding="utf-8")
    return html_dir


def test_upload_djv_html_writes_files_and_latest_pointer(djv_export):
    store = RecordingObjectStore()

    metadata = upload_djv_html("2026-2", djv_export, store, "bucket")

    assert sorted(store.files) == [
        "raw/djv_html/2026-2/html/C.X Testområde.html",
        "raw/djv_html/2026-2/html/IndholdsfortegnelseDen juridiske vejledning 2026-2.html",
        "raw/djv_html/2026-2/html/Lovforkortelser mv.html",
    ]
    latest = store.json["raw/djv_html/2026-2/latest.json"]
    assert latest["data_version"] == metadata["raw_data_version"]
    assert latest["manifest_key"] == "raw/djv_html/2026-2/manifest.json"
    assert [o["path"] for o in latest["objects"]] == [
        "C.X Testområde.html",
        "IndholdsfortegnelseDen juridiske vejledning 2026-2.html",
        "Lovforkortelser mv.html",
    ]
    assert metadata["file_count"] == 3


def test_upload_djv_html_rejects_wrong_edition(djv_export):
    with pytest.raises(ValueError, match="not partition 2026-1"):
        upload_djv_html("2026-1", djv_export, RecordingObjectStore(), "bucket")


def test_download_latest_djv_html_rejects_nested_paths(tmp_path):
    store = PointerStore({"objects": [{"key": "raw/x", "path": "../x.html"}]})

    with pytest.raises(ValueError, match="invalid"):
        download_latest_djv_html("2026-2", store, tmp_path)


def test_djv_raw_round_trip_and_build(djv_export, tmp_path):
    writer = RecordingObjectStore()
    upload_djv_html("2026-2", djv_export, writer, "bucket")
    reader = PointerStore(writer.json["raw/djv_html/2026-2/latest.json"], writer.bytes)

    restored = tmp_path / "restored"
    download_latest_djv_html("2026-2", reader, restored)
    metadata = build_djv_outputs(restored, tmp_path / "parsed" / "2026-2", "2026-2")

    out = tmp_path / "parsed" / "2026-2"
    assert sorted(p.name for p in out.iterdir()) == [
        "build.log",
        "chunks.jsonl",
        "djv.sqlite",
        "law_references.jsonl",
        "parser_warnings.txt",
    ]
    assert metadata["edition"] == "2026-2"
    assert metadata["section_count"] == 2
    assert metadata["law_reference_count"] == 4
    with sqlite3.connect(out / "djv.sqlite") as conn:
        assert conn.execute("SELECT oid FROM sections WHERE id = 'C.X.1'").fetchone() == (101,)
    refs = [json.loads(line) for line in (out / "law_references.jsonl").open(encoding="utf-8")]
    ksl69 = next(r for r in refs if r["anker"] == "P69")
    assert (ksl69["doc_id"], ksl69["lov"], ksl69["paragraf"], ksl69["stk"]) == (
        "lta/2024/460",
        "KSL",
        "69",
        "2",
    )


def test_eli_target_uses_anchor_and_only_matching_stk():
    assert eli_target({"doc_id": "lta/2024/460", "anker": "P69", "paragraf": "69", "stk": "2"}) == (
        "/eli/lta/2024/460",
        "/par/69",
        "/par/69/stk/2",
    )
    # The link text names a different paragraph than the anchor: keep the anchor, drop stk.
    assert eli_target(
        {"doc_id": "lta/2025/409", "anker": "P1", "paragraf": "55 A", "stk": "1"}
    ) == ("/eli/lta/2025/409", "/par/1", None)
    assert eli_target({"doc_id": "lta/2024/1", "anker": "p8a"}) == (
        "/eli/lta/2024/1",
        "/par/8A",
        None,
    )
    assert eli_target({"doc_id": "r0710/12345", "anker": "P3"}) == (None, "/par/3", None)


def test_build_law_links_matches_retsinfo_units(djv_export, tmp_path):
    out = tmp_path / "parsed" / "2026-2"
    build_djv_outputs(djv_export, out, "2026-2")
    retsinfo_db = _retsinfo_db(tmp_path)

    metadata = build_law_links(out / "law_references.jsonl", retsinfo_db, out / "law_links.sqlite")

    with sqlite3.connect(out / "law_links.sqlite") as conn:
        rows = dict(conn.execute("SELECT anker || '|' || doc_id, match_level FROM law_links"))
    assert rows == {
        "P69|lta/2024/460": "stk",
        "P70|lta/2024/460": "dokument",
        "|lta/2023/1": "dokument_mangler",
        "P3|r0710/12345": "ikke_eli",
    }
    assert metadata["eli_link_count"] == 3
    assert metadata["document_coverage"] == round(2 / 3, 4)
    assert metadata["paragraph_coverage"] == 0.5


def test_build_law_links_falls_back_to_paragraph_and_weights_by_count(tmp_path):
    refs = tmp_path / "law_references.jsonl"
    _write_jsonl(
        refs,
        [
            {"doc_id": "lta/2024/460", "anker": "P69", "paragraf": "69", "stk": "9", "n": 5},
            {"doc_id": "lta/2023/1", "anker": "", "n": 5},
            {"doc_id": "accn/A20100140329", "anker": "P3", "n": 2},
            {"doc_id": "accn/B20240046005", "anker": "P69", "n": 3},
        ],
    )

    metadata = build_law_links(refs, _retsinfo_db(tmp_path), tmp_path / "links.sqlite")

    with sqlite3.connect(tmp_path / "links.sqlite") as conn:
        row = conn.execute(
            "SELECT match_level, eli_fragment, retsinfo_unit_id FROM law_links WHERE n = 5"
            " AND doc_id = 'lta/2024/460'"
        ).fetchone()
    assert row == ("paragraf", "/par/69", "dokument-paragraf-69")
    # The ACCN link resolves through the accession number to KSL § 69.
    assert metadata["links_paragraf"] == 5 + 3
    assert metadata["document_coverage"] == round(8 / 13, 4)
    assert metadata["paragraph_coverage"] == 1.0
    assert metadata["links_ikke_eli_by_kind"] == {"accn": 2}
    assert metadata["retsinfo_document_count"] == 1


def test_build_law_links_requires_retsinfo_db(tmp_path):
    refs = tmp_path / "law_references.jsonl"
    _write_jsonl(refs, [{"doc_id": "lta/2024/460", "anker": "P69", "n": 1}])

    with pytest.raises(FileNotFoundError, match="retsinfo_documents_sqlite"):
        build_law_links(refs, tmp_path / "missing.sqlite", tmp_path / "links.sqlite")


def test_build_law_links_rejects_refs_without_eli_links(tmp_path):
    refs = tmp_path / "law_references.jsonl"
    _write_jsonl(refs, [{"doc_id": "", "anker": "", "n": 1}])

    with pytest.raises(ValueError, match="no DJV ELI links"):
        build_law_links(refs, _retsinfo_db(tmp_path), tmp_path / "links.sqlite")
    assert not (tmp_path / "links.sqlite").exists()


def test_build_djv_outputs_keeps_previous_edition_when_rebuild_fails(
    djv_export, tmp_path, monkeypatch
):
    out = tmp_path / "parsed" / "2026-2"
    build_djv_outputs(djv_export, out, "2026-2")
    before = (out / "chunks.jsonl").read_bytes()

    def fail(*args, **kwargs):
        raise SystemExit("dobbelt chunk-id")

    monkeypatch.setattr(parsed.chunk, "main", fail)
    with pytest.raises(RuntimeError, match="dobbelt chunk-id"):
        build_djv_outputs(djv_export, out, "2026-2")

    assert (out / "chunks.jsonl").read_bytes() == before
    assert [p.name for p in out.parent.iterdir()] == ["2026-2"]


def test_build_djv_outputs_rejects_wrong_edition_before_touching_output(djv_export, tmp_path):
    out = tmp_path / "parsed" / "2026-1"

    with pytest.raises(ValueError, match="not 2026-1"):
        build_djv_outputs(djv_export, out, "2026-1")
    assert not out.parent.exists() or not any(out.parent.iterdir())


def test_upload_djv_html_data_version_follows_content(djv_export):
    first = upload_djv_html("2026-2", djv_export, RecordingObjectStore(), "bucket")
    again = upload_djv_html("2026-2", djv_export, RecordingObjectStore(), "bucket")
    main = djv_export / "C.X Testområde.html"
    main.write_text(main.read_text(encoding="utf-8") + " ", encoding="utf-8")
    changed = upload_djv_html("2026-2", djv_export, RecordingObjectStore(), "bucket")

    assert first["raw_data_version"] == again["raw_data_version"]
    assert changed["raw_data_version"] != first["raw_data_version"]
    assert first["skipped_files"] == ["notes.html"]


@pytest.mark.parametrize(
    "missing",
    [
        "IndholdsfortegnelseDen juridiske vejledning 2026-2.html",
        "Lovforkortelser mv.html",
        "C.X Testområde.html",
    ],
)
def test_upload_djv_html_requires_complete_export(djv_export, missing):
    (djv_export / missing).unlink()
    store = RecordingObjectStore()

    with pytest.raises(ValueError):
        upload_djv_html("2026-2", djv_export, store, "bucket")
    assert store.files == {}


@pytest.mark.parametrize(
    "latest",
    [
        None,
        {},
        {"objects": "x"},
        {"objects": []},
        {"objects": [{"path": "C.X Test.html"}]},
        {"objects": [{"key": "k", "path": "notes.html"}]},
    ],
)
def test_download_latest_djv_html_rejects_invalid_pointer(tmp_path, latest):
    with pytest.raises(ValueError, match="invalid"):
        download_latest_djv_html("2026-2", PointerStore(latest), tmp_path)


def test_definitions_load_with_djv_job():
    from src.definitions import defs

    job = defs.resolve_job_def("djv_pipeline")
    assert job.partitions_def is not None
    assert job.partitions_def.get_partition_keys() == ["2026-2"]


def _retsinfo_db(tmp_path):
    partition = tmp_path / "retsinfo" / "lta" / "2024"
    partition.mkdir(parents=True)
    _write_jsonl(
        partition / "documents.jsonl",
        [
            {
                "payload_id": "ksl",
                "eli_uri": "/eli/lta/2024/460",
                "accession_number": "B20240046005",
                "title": "Kildeskatteloven",
            }
        ],
    )
    _write_jsonl(
        partition / "units.jsonl",
        [
            {"payload_id": "ksl", "unit_id": "dokument", "sort_order": 0},
            {
                "payload_id": "ksl",
                "unit_id": "dokument-paragraf-69",
                "eli_fragment": "/par/69",
                "sort_order": 1,
            },
            {
                "payload_id": "ksl",
                "unit_id": "dokument-paragraf-69-stk-2",
                "eli_fragment": "/par/69/stk/2",
                "sort_order": 2,
            },
        ],
    )
    for name in ("texts", "source_positions", "references", "failures"):
        _write_jsonl(partition / f"{name}.jsonl", [])
    db_path = tmp_path / "retsinformation_documents.sqlite"
    build_retsinfo_sqlite(tmp_path / "retsinfo", db_path)
    return db_path


def _write_jsonl(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


class RecordingObjectStore:
    def __init__(self):
        self.files = {}
        self.bytes = {}
        self.json = {}

    def put_file(self, key, path, content_type):
        self.files[key] = content_type
        self.bytes[key] = path.read_bytes()

    def put_json(self, key, value):
        self.json[key] = value


class PointerStore:
    def __init__(self, latest, objects=None):
        self.latest = latest
        self.objects = objects or {}

    def get_json(self, key):
        assert key == "raw/djv_html/2026-2/latest.json"
        return self.latest

    def get_object(self, key):
        return self.objects[key]
