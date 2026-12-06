# opensourcelaw pipelines

This repository uses a raw Nix flake for Python and Dagster development.

The flake keeps the setup small and portable for Linux and macOS without requiring an additional tool such as `devenv`. Nix provides Python 3.12 and `uv`; `uv.lock` is converted into a Nix-built virtualenv with `uv2nix`.

## Environment

Use the Nix dev shell as the only Python environment. It builds the Python 3.12 virtualenv from `uv.lock`; do not run `uv sync` or create a local `.venv` for this repo.

Allow direnv once:

```sh
direnv allow
```

Then open Zed from the launcher. Do not launch Zed from inside `nix develop` or an already-loaded direnv shell.

Zed is configured to start Basedpyright and Roslyn through `nix develop`, so Python analysis and C# analysis see the Nix-provided Python virtualenv and .NET SDK even when Zed was opened from the launcher. Stale `.venv` or `result` entries are disposable local artifacts.

For agents and shells without direnv, prefix commands with `nix develop -c`, for example `nix develop -c python -m pytest`.

## Usage

Enter the development shell:

```sh
nix develop
```

Run Python with Dagster available:

```sh
python -c "import dagster; print(dagster.__version__)"
```

Validate the Dagster definitions:

```sh
dagster definitions validate
```

Start the local Dagster UI:

```sh
dagster dev
```

## Local S3 Viewer

Start the SeaweedFS S3 endpoint:

```sh
sudo docker compose -f compose.dev.yaml up -d seaweedfs
```

Open it in STU:

```sh
stu-seaweedfs
```

To jump straight to the pipeline's default raw bucket:

```sh
stu-seaweedfs --bucket opensourcelaw-raw
```

## Retsinformation Raw Ingest

The first Dagster asset chain fetches raw source data from `retsinformation.dk`, then parses downloaded XML:

```text
retsinfo_sitemap_index -> retsinfo_sitemap_pages -> retsinfo_documents -> retsinfo_parsed_documents
```

This intentionally stops before normalization, embedding, or vector index syncing.

Durable local outputs are written under `data/ingest` by default:

```text
data/ingest/discovery/sitemap_pages/...
data/ingest/raw/retsinformation_eli/...
data/ingest/raw/retsinformation_documents/<document_type>/<year>/xml/*.xml
data/ingest/raw/retsinformation_documents/<document_type>/<year>/failures.jsonl
data/ingest/raw/retsinformation_documents/<document_type>/<year>/manifest.json
data/ingest/parsed/retsinformation_documents/<document_type>/<year>/*.jsonl
data/ingest/parsed/retsinformation_documents/<document_type>/<year>/manifest.json
data/ingest/metadata/raw_fetches.jsonl
data/ingest/metadata/changed_raw_fetches.jsonl
data/ingest/runs/<dagster-run-id>/...
```

Document downloads are materialized as metadata only: Dagster stores counts and file paths, while document bodies stay as XML files. Keep that boundary until an object store or real IO manager is needed.

Useful local overrides:

```sh
export OPENSOURCELAW_INGEST_ROOT=/tmp/opensourcelaw-ingest
export OPENSOURCELAW_RETSINFO_SITEMAP_PAGES=1
export OPENSOURCELAW_RETSINFO_MAX_ITEMS=25
```

To use an explicit source config, start from:

```sh
export OPENSOURCELAW_SOURCES_FILE=config/retsinformation.sources.example.json
```

The built-in default is intentionally capped to one sitemap page and 25 raw fetches so a developer does not accidentally mirror the whole site. For a full run, use the example config with `sitemap_pages` set to `19` and `max_items` set to `null`.

The storage boundary is currently filesystem-based. A local RustFS/S3 setup would make sense once an S3 object-store implementation is added behind the same store interface; for this first milestone, the filesystem store keeps local runs simple and testable.

## DJV (Den juridiske vejledning)

The `djv` asset group adds Skattestyrelsen's Den juridiske vejledning (DJV) as a second source next to Retsinformation. It is partitioned by DJV edition (for example `2026-2`):

```text
djv_html -> djv_parsed -> djv_law_links (also depends on retsinfo_documents_sqlite)
```

- `djv_html` uploads the HTML export for one edition to the raw bucket under `raw/djv_html/<edition>/` (`html/`, `manifest.json`, and a `latest.json` pointer with the same shape as the Retsinformation raw documents).
- `djv_parsed` restores the HTML from S3 and writes `data/ingest/parsed/djv/<edition>/`: `djv.sqlite` (sections, references, full-text index), `chunks.jsonl` (search chunks with stable ids), `law_references.jsonl` (one row per section, Retsinformation URL and link text, with a count `n`), `parser_warnings.txt` and `build.log`.
- `djv_law_links` matches DJV's Retsinformation links to `retsinformation_documents.sqlite` by ELI (`/eli/lta/2024/460` on documents, `/par/69/stk/2` on units; old ACCN links through the accession number) and writes `data/ingest/parsed/djv_law_links/<edition>/law_links.sqlite`. Each link gets a `match_level`: `stk`, `paragraf`, `dokument`, `dokument_mangler` (not in the Retsinformation database) or `ikke_eli` (no ELI address known). Its check `retsinfo_document_coverage` warns when fewer than 95% of the ELI links resolve to a parsed Retsinformation document. A capped Retsinformation run will almost certainly warn; `retsinfo_document_count` in the metadata shows how complete the database was.

To run it locally:

1. Save the DJV export from info.skat.dk into `data/djv_html/<edition>/` (or set `OPENSOURCELAW_DJV_HTML_ROOT`). DJV has no download API. The folder needs the main documents (`A.A ...` to `I.A ...`), one table of contents (`Indholdsfortegnelse...<edition>.html`) and `Lovforkortelser mv.html`; `Om Den juridiske vejledning.html` is optional. Other `.html` files are skipped and listed in the metadata.
2. Start SeaweedFS (see "Local S3 Viewer") and `dagster dev`.
3. Materialize `retsinfo_documents_sqlite` first if you want meaningful law-link coverage.
4. Launch the `djv_pipeline` job for the edition partition. It has no schedule, because a new edition is saved by hand. A new edition is added to `DJV_EDITIONS` in `src/assets/djv/html_raw.py`.

The DJV code in `src/djv/` is copied from a separate DJV search project. Keep the copies identical to the originals (only import lines differ) so later fixes can be carried over.

## Dependencies

Add Python dependencies with `uv`, then re-enter the Nix shell so `uv2nix` can rebuild the virtualenv from the updated lockfile:

```sh
uv add --no-sync dagster-postgres
nix develop
```
