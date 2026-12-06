"""DJV (Den juridiske vejledning): parser, chunker and law-reference journal.

`parse.py`, `chunk.py` and `lawrefs.py` are copies from a separate, private DJV
search project (`src/djv/ingest/`, commit 41252da6bad7). Only their import lines
differ, so they can be compared line by line with the originals and updated by
copying again. Usage lines and README references inside the copies refer to that
project. `djv_version_from_html` lives in `djv/sources/base.py` there.
"""

import re
from pathlib import Path

EDITION_RE = re.compile(r"(\d{4}-\d)")


def djv_version_from_html(src: str | Path) -> str:
    """Read the edition from the table of contents' file name ("... vejledning 2026-2.html")."""
    for p in sorted(Path(src).glob("Indholdsfortegnelse*.html")):
        m = EDITION_RE.search(p.name)
        if m:
            return m.group(1)
    raise ValueError(f"no DJV edition in a table of contents file name in {src}")
