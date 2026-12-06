"""DJV (Den juridiske vejledning): parser, chunker og lovjournal.

`parse.py`, `chunk.py` og `lawrefs.py` er kopieret fra DJV-Retrieval-Claude
(`src/djv/ingest/`, commit 41252da6bad7). Kun import-stierne og
`djv_version_from_html` er ændret, så filerne kan sammenlignes linje for linje
med originalen. Ret fejl dér først og kopiér igen.
"""

import re
from pathlib import Path

EDITION_RE = re.compile(r"(\d{4}-\d)")


def djv_version_from_html(src: str | Path) -> str:
    """Læs udgaven fra indholdsfortegnelsens filnavn ("... vejledning 2026-2.html")."""
    for p in Path(src).glob("Indholdsfortegnelse*.html"):
        m = EDITION_RE.search(p.name)
        if m:
            return m.group(1)
    raise ValueError(f"fandt ingen DJV-udgave i {src}")
