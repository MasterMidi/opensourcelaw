"""Lovjournal: hvert link fra DJV til Retsinformation, og hvilke afsnit der henviser.

Kun DJV-eksporten læses; intet hentes fra Retsinformation. Ud kommer tre CSV-filer:

- `lovhenvisninger.csv`: én række pr. (afsnit, link): DJV-udgave, afsnit, hovedområde, lov, §, stk.,
  dokument-id, anker, linktekst, URL og antal forekomster i afsnittet.
- `love.csv`: én række pr. dokument (lov/bekendtgørelse i en bestemt version): antal links,
  afsnit og hovedområder, og hvilke hovedområder.
- `paragraffer.csv`: det samme pr. (dokument, §).

Dokument-id (`doc_id`) normaliseres, så samme dokument kan kobles på tværs af linkformater:
- ELI: `https://www.retsinformation.dk/eli/lta/2024/460#P69` → `lta/2024/460`, anker `P69`
- gamle ACCN-links: `…/_GETDOC_/ACCN/A20100140329_P69` → `accn/A20100140329`, anker `P69`
  (Retsinformation har også ELI-adresser på formen `/eli/accn/<nr>`)
- gamle formular-links: `…/Forms/R0710.aspx?id=12345#P3` → `r0710/12345`, anker `P3`
  (kan ikke omsættes til ELI uden opslag hos Retsinformation)
Andet beholdes med tomt `doc_id` og rå URL.

Brug: `djv lovjournal --src <DJV-HTML> --out <mappe>`.
"""

from __future__ import annotations

import csv
import re
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from lxml import html as LH

from src.djv import parse as P
from src.djv import djv_version_from_html
from src.djv.chunk import parse_file

ACCN_RE = re.compile(r"/_GETDOC_/ACCN/([A-Z]+\d+)(?:_(P\w+))?", re.I)
FORMS_RE = re.compile(r"/forms/(r\d+)\.aspx", re.I)
HOSTS = ("retsinformation.dk", "retsinfo.dk")


def doc_id(url: str) -> tuple[str, str]:
    """URL → (dokument-id, anker). Tom streng, hvis formatet er ukendt."""
    u = urlparse(url)
    anchor = u.fragment or ""
    if m := P.ELI_RE.search(u.path):
        return f"{m.group(1)}/{m.group(2)}/{m.group(3)}".lower(), anchor
    if m := ACCN_RE.search(u.path):
        return f"accn/{m.group(1).upper()}", anchor or (m.group(2) or "")
    if m := FORMS_RE.search(u.path):
        ids = parse_qs(u.query).get("id")
        if ids:
            return f"{m.group(1).lower()}/{ids[0]}", anchor
    return "", anchor


def area(section: str) -> str:
    """'C.F.3.1.4' → 'C.F' (hovedområde = DJV-dokument)."""
    return ".".join(section.split(".")[:2])


def extract(src: Path, version: str = ""):
    """Gå alle DJV-filer igennem; giv én dict pr. (afsnit, URL, linktekst) med antal."""
    P.LAWS = P.LawNames(P.load_law_abbrs(src / "Lovforkortelser mv.html"))
    files = sorted(
        p
        for p in src.glob("*.html")
        if re.match(r"^[A-I]\.[A-Z] ", p.name) or p.name.startswith("Om Den")
    )
    for f in files:
        for sec in parse_file(f):
            if not sec["body"].strip():
                continue
            nr = sec["nr"] or sec["caption"]
            root = LH.fragment_fromstring(sec["body"], create_parent="div")
            rows: dict[tuple, dict] = {}
            eli_abbr: dict = {}
            for a in root.iter("a"):
                href = (a.get("href") or "").strip()
                if not any(h in urlparse(href).netloc.lower() for h in HOSTS):
                    continue
                d = P.parse_law_link(a, href, eli_abbr)
                if not d:
                    continue  # tomme anker-dubletter i eksporten
                did, anchor = doc_id(href)
                key = (href, d["text"])
                if key in rows:
                    rows[key]["n"] += 1
                    continue
                rows[key] = {
                    "djv_version": version,
                    "afsnit": nr,
                    "omraade": area(nr) if sec["nr"] else "",
                    "afsnit_titel": sec["title"],
                    "lov": d["abbr"] or "",
                    "paragraf": d["para"] or "",
                    "stk": d["stk"] or "",
                    "doc_id": did,
                    "anker": anchor,
                    "linktekst": d["text"],
                    "url": href,
                    "n": 1,
                }
            yield from rows.values()


def _write(path: Path, rows: list[dict]) -> None:
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]) if rows else ["tom"])
        w.writeheader()
        w.writerows(rows)


def summarize(refs: list[dict], key) -> list[dict]:
    """Saml henvisninger pr. nøgle: antal links, afsnit, hovedområder og mest brugte lovnavn."""
    groups: dict[tuple, dict] = defaultdict(
        lambda: {"links": 0, "afsnit": set(), "omraader": set(), "lov": Counter()}
    )
    for r in refs:
        k = key(r)
        if not k[0]:
            continue
        g = groups[k]
        g["links"] += r["n"]
        g["afsnit"].add(r["afsnit"])
        if r["omraade"]:
            g["omraader"].add(r["omraade"])
        if r["lov"]:
            g["lov"][r["lov"]] += r["n"]
    out = []
    for k, g in groups.items():
        out.append(
            {
                "doc_id": k[0],
                **({"paragraf": k[1]} if len(k) > 1 else {}),
                "lov": g["lov"].most_common(1)[0][0] if g["lov"] else "",
                "links": g["links"],
                "antal_afsnit": len(g["afsnit"]),
                "antal_omraader": len(g["omraader"]),
                "omraader": " ".join(sorted(g["omraader"])),
            }
        )
    out.sort(key=lambda r: (-r["antal_omraader"], -r["antal_afsnit"], r["doc_id"]))
    return out


def main(src: str | Path, out: str | Path) -> dict[str, int]:
    src, out = Path(src), Path(out)
    out.mkdir(parents=True, exist_ok=True)
    try:
        version = djv_version_from_html(src)
    except ValueError:
        version = ""  # ingen indholdsfortegnelse med udgave i filnavnet
    refs = list(extract(src, version))
    laws = summarize(refs, lambda r: (r["doc_id"],))
    paras = summarize(refs, lambda r: (r["doc_id"], r["paragraf"]) if r["paragraf"] else ("",))
    _write(out / "lovhenvisninger.csv", refs)
    _write(out / "love.csv", laws)
    _write(out / "paragraffer.csv", paras)
    stats = {
        "henvisninger": len(refs),
        "links": sum(r["n"] for r in refs),
        "dokumenter": len(laws),
        "paragraffer": len(paras),
        "uden_doc_id": sum(r["n"] for r in refs if not r["doc_id"]),
    }
    print(", ".join(f"{k}: {v}" for k, v in stats.items()))
    return stats
