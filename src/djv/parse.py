#!/usr/bin/env python3
"""DJV 2026-2 HTML -> SQLite.

En post pr. afsnit (captionTextN-overskrift) med nummer, titel, niveau, sti,
ren tekst (markdown-agtig) og udtrukne henvisninger (interne oid-links,
lov og §, SKM-numre, EU-domme, øvrige afgørelser).

Brug:
    python3 djv_parser.py --src /mnt/project-files/DJV-HTML --db djv.sqlite
"""

from __future__ import annotations

import argparse
import json
import re
import sqlite3
import time
import zlib
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import lxml.html
from lxml import etree

# ---------------------------------------------------------------- regexes
SEC_NR_RE = re.compile(r"^([A-I]\.[A-Z](?:\.\d+)*)\.?\s+(.*)$", re.S)
TITLE_PREFIX = "Linket dirigerer dig til:"
SKM_RE = re.compile(r"\bSKM\s?(\d{4})\s?\.\s?(\d+)\s?\.\s?([A-ZÆØÅ]{1,6})\b")
EU_CASE_RE = re.compile(r"\b([CT])-(\d{1,4})/(\d{2})\b")
OTHER_DEC_RE = re.compile(r"\b(TfS|LSRM|UfR|LSR)\s?(\d{4})[,.]?\s?(\d+)\b")
STK_RE = re.compile(r"^\s*,?\s*stk\.\s*(\d+(?:\s*(?:-|–|og|,)\s*\d+)*)")
PARA_IN_TEXT_RE = re.compile(r"§§?\s*(\d+\s?[A-Za-zÆØÅæøå]?)(?![\w])")
LAW_TEXT_RE = re.compile(
    r"(?<![\wÆØÅæøå])([A-ZÆØÅ][A-ZÆØÅa-zæøå\-]{0,14}|[A-ZÆØÅa-zæøå\-]+(?:lovens|loven|bekendtgørelsens|bekendtgørelsen))\s+§§?\s*"
    r"(\d+(?:\s?[A-Za-zÆØÅæøå](?![\wÆØÅæøå]))?"
    r"(?:\s*(?:,|og|eller|-|–)\s*\d+(?:\s?[A-Za-zÆØÅæøå](?![\wÆØÅæøå]))?(?=[\s,.;)]|$))*)"
)
ELI_RE = re.compile(r"/eli/(\w+)/(\d{4})/(\d+)", re.I)
ANCHOR_P_RE = re.compile(r"^P(\d+)([A-Za-z]?)$", re.I)
WS_RE = re.compile(r"[\s  ​]+")
BLANKS_RE = re.compile(r"\n{3,}")

BLOCK_TAGS = {
    "p",
    "div",
    "ul",
    "ol",
    "table",
    "tbody",
    "thead",
    "blockquote",
    "section",
    "article",
    "pre",
    "hr",
    "dl",
    "dd",
    "dt",
}
HEAD_TAGS = {"h1", "h2", "h3", "h4", "h5", "h6"}


def norm_ws(s: str) -> str:
    return WS_RE.sub(" ", s).strip()


# ---------------------------------------------------------- html -> text
def html_to_text(nodes) -> str:
    """Markdown-agtig tekst: ### underoverskrifter, '- ' lister, ' | ' tabeller."""
    out: list[str] = []

    def emit(s):
        out.append(s)

    def emit_inline(s):
        # linjeskift i HTML-kilden er bare mellemrum
        out.append(s.replace("\n", " ").replace("\r", " "))

    def walk(el, list_depth=0):
        if not isinstance(el.tag, str):  # kommentarer, PI
            if el.tail:
                emit_inline(el.tail)
            return
        tag = el.tag.lower()
        if tag in ("script", "style", "img"):
            pass
        elif tag == "br":
            emit("\n")
        elif tag in HEAD_TAGS:
            t = norm_ws(el.text_content())
            if t:
                emit(f"\n\n### {t}\n\n")
        elif tag == "table":
            emit("\n\n")
            for row in table_rows(el):
                if any(row):
                    emit(" | ".join(row) + "\n")
            emit("\n")
        elif tag == "li":
            emit("\n" + "  " * max(list_depth - 1, 0) + "- ")
            if el.text:
                emit_inline(el.text)
            for ch in el:
                walk(ch, list_depth)
            emit("\n")
        else:
            is_block = tag in BLOCK_TAGS
            depth = list_depth + 1 if tag in ("ul", "ol") else list_depth
            if is_block:
                emit("\n")
            if el.text:
                emit_inline(el.text)
            for ch in el:
                walk(ch, depth)
            if is_block:
                emit("\n")
        if el.tail:
            emit_inline(el.tail)

    for n in nodes:
        walk(n)
    raw = "".join(out)
    lines = [
        norm_ws(l)
        if not l.lstrip().startswith("- ")
        else (l[: len(l) - len(l.lstrip())] + norm_ws(l))
        for l in raw.split("\n")
    ]
    # fjern indrykning fra tomme linjer og saml
    text = "\n".join(l.rstrip() for l in lines)
    text = BLANKS_RE.sub("\n\n", text).strip()
    return text


def table_rows(table) -> list[list[str]]:
    rows = []
    for tr in table.iter("tr"):
        # kun rækker der hører direkte til denne tabel (ikke indlejrede)
        if tr.getparent() is not None and closest_table(tr) is not table:
            continue
        cells = [
            norm_ws(td.text_content())
            for td in tr
            if isinstance(td.tag, str) and td.tag in ("td", "th")
        ]
        rows.append(cells)
    return rows


def closest_table(el):
    p = el.getparent()
    while p is not None and p.tag != "table":
        p = p.getparent()
    return p


# ------------------------------------------------------------ references
def following_text(a, limit=60) -> str:
    """Tekst lige efter et link (også hvis den hænger på et tomt anker bagefter)."""
    parts, el = [a.tail or ""], a
    while len("".join(parts)) < limit and el is not None:
        sib = el.getnext()
        while sib is not None and len("".join(parts)) < limit:
            if isinstance(sib.tag, str):
                parts.append(sib.text_content())
            parts.append(sib.tail or "")
            sib = sib.getnext()
        el = el.getparent()
        if el is not None and el.tag in ("p", "li", "td", "div"):
            break  # bliv i samme tekstblok
        if el is not None:
            parts.append(el.tail or "")
    return "".join(parts)[:limit]


def parse_law_link(a, href: str, eli_abbr: dict):
    """retsinformation-link -> dict med lov, §, stk, ELI."""
    txt = norm_ws(a.text_content())
    if not txt:
        return None  # tomme anker-dubletter i eksporten
    u = urlparse(href)
    eli = ELI_RE.search(u.path)
    eli_id = f"{eli.group(1).lower()}/{eli.group(2)}/{eli.group(3)}" if eli else None
    para = None
    m = ANCHOR_P_RE.match(u.fragment or "")
    if m:
        para = (m.group(1) + (" " + m.group(2).upper() if m.group(2) else "")).strip()
    abbr = None
    mt = re.match(r"^(.*?)\s*§§?\s*(\d+\s?[A-Za-zÆØÅæøå]?)\b", txt)
    if mt:
        abbr = mt.group(1).strip() or None
        para_txt = re.sub(r"\s+", " ", mt.group(2)).strip()
        para_txt = (
            re.sub(r"(\d)([A-Za-zæøå])$", r"\1 \2", para_txt).upper()
            if re.search(r"[A-Za-z]$", para_txt)
            else para_txt
        )
        para = para_txt or para
    # stk. står ofte lige efter linket: "LL § 3, stk. 1"
    stk = None
    if abbr:
        abbr = LAWS.norm(abbr) or abbr  # link: behold rå tekst hvis ukendt (ELI afgør)
    if eli_id and abbr:
        eli_abbr[eli_id] = abbr
        eli_abbr["_last"] = abbr
    elif eli_id and not abbr and para and re.fullmatch(r"\d+\s?[A-Za-z]?", txt):
        # "KSL §§ 1 eller 2": andet link har kun teksten "2" -> arv forkortelse (antagelse)
        abbr = eli_abbr.get(eli_id) or eli_abbr.get("_last")
    ms = re.search(r"stk\.\s*(\d+(?:\s*(?:-|–|og|,)\s*\d+)*)", txt) or STK_RE.match(
        norm_ws(following_text(a))
    )
    if ms:
        stk = norm_ws(ms.group(1))
    return {"text": txt, "abbr": abbr, "para": para, "stk": stk, "eli": eli_id, "url": href}


class LawNames:
    """Normaliserer lovhenvisninger: 'LL', 'ligningslovens', 'Ligningsloven' -> 'LL'.
    Kendte navne slås op i Lovforkortelser mv.; ukendte '-loven(s)' gemmes som
    nominativ med små bogstaver (fx 'konkursloven')."""

    LAWWORD = re.compile(r"(loven|bekendtgørelsen|anordningen)$")

    def __init__(self, pairs):
        self.abbrs = {a for a, _ in pairs} | {
            "TFL",
            "SFL",
            "LL",
            "PSL",
            "KSL",
            "SL",
            "ABL",
            "KGL",
            "AL",
            "EBL",
            "ML",
            "DBSL",
        }
        self.name2abbr = {}
        for a, n in pairs:
            for part in re.split(r"[,;/]| og ", n):
                part = part.strip().lower()
                if part:
                    self.name2abbr.setdefault(part, a)

    def norm(self, raw: str | None):
        if not raw:
            return None
        raw = raw.strip()
        if raw in self.abbrs:
            return raw
        low = raw.lower()
        if low.endswith("ens") or low.endswith("ets"):
            low = low[:-1]
        if low in self.name2abbr:
            return self.name2abbr[low]
        if self.LAWWORD.search(low):
            return low
        return None


LAWS = LawNames([])


def norm_law_target(abbr, para):
    if abbr and para:
        return f"{abbr} § {para}"
    if para:
        return f"§ {para}"
    return abbr


def extract_refs(nodes, oid2sec: dict, law_abbrs: set):
    refs: dict[tuple, dict] = {}

    def add(kind, target, source, **kw):
        key = (kind, target, kw.get("stk"), source)
        r = refs.get(key)
        if r:
            r["n"] += 1
        else:
            refs[key] = {"kind": kind, "target": target, "source": source, "n": 1, **kw}

    eli_abbr: dict = {}
    for root in nodes:
        if not isinstance(root.tag, str):
            continue
        for a in root.iter("a"):
            href = (a.get("href") or "").strip()
            if not href:
                continue
            txt = norm_ws(a.text_content())
            host = urlparse(href).netloc.lower()
            if "info.skat.dk" in host or href.startswith("#i"):
                q = parse_qs(urlparse(href).query)
                oid = None
                if "oid" in q:
                    try:
                        oid = int(q["oid"][0])
                    except ValueError:
                        pass
                elif href.startswith("#i") and href[2:].isdigit():
                    oid = int(href[2:])
                title = (a.get("title") or "").replace(TITLE_PREFIX, "").strip()
                sec = oid2sec.get(oid) if oid else None
                if not sec:
                    m = SEC_NR_RE.match(title)
                    if m:
                        sec = m.group(1)  # antagelse: title-nummer er pålideligt
                if sec:
                    add("internal", sec, "link", oid=oid, text=txt or None)
                    continue
                ms = SKM_RE.search(txt)
                if ms:
                    add(
                        "skm",
                        "SKM{}.{}.{}".format(*ms.groups()),
                        "link",
                        oid=oid,
                        text=title or None,
                    )
                    continue
                if re.search(r"\w\w", txt):
                    add("skat_doc", txt, "link", oid=oid, text=title or None, url=href)
            elif "retsinformation.dk" in host or "retsinfo.dk" in host:
                d = parse_law_link(a, href, eli_abbr)
                if d and re.search(r"\w", d["text"]):
                    if d["para"] and d["abbr"]:
                        kind, tgt = "law", norm_law_target(d["abbr"], d["para"])
                    else:  # lov/bekendtgørelse/lovforslag uden § (eller § uden kendt lov)
                        kind, tgt = "law_doc", (d["eli"] or d["text"])
                    add(
                        kind,
                        tgt,
                        "link",
                        law_abbr=d["abbr"],
                        para=d["para"],
                        stk=d["stk"],
                        eli=d["eli"],
                        url=href,
                        text=d["text"],
                    )
            elif "eur-lex.europa.eu" in host:
                if txt:
                    add("eu_law", txt, "link", url=href)
            elif "curia.europa.eu" in host:
                m = EU_CASE_RE.search(txt)
                add(
                    "eu_case",
                    "{}-{}/{}".format(*m.groups()) if m else (txt or href),
                    "link",
                    url=href,
                )
            elif txt and host:
                add("external", host, "link", url=href, text=txt)
    return refs, add


def extract_text_refs(text: str, add, law_abbrs: set):
    for m in SKM_RE.finditer(text):
        add("skm", "SKM{}.{}.{}".format(*m.groups()), "text")
    for m in EU_CASE_RE.finditer(text):
        add("eu_case", "{}-{}/{}".format(*m.groups()), "text")
    for m in OTHER_DEC_RE.finditer(text):
        add("decision_other", f"{m.group(1)} {m.group(2)}, {m.group(3)}", "text")
    # Lov + § i fritekst. Antagelse: kun forkortelser fra Lovforkortelser mv.
    # (plus få varianter) tælles, så "lovens § 3" o.l. ikke medtages.
    P = r"\d+(?:\s?[A-Za-zÆØÅæøå](?![\wÆØÅæøå]))?"
    for m in LAW_TEXT_RE.finditer(text):
        abbr = LAWS.norm(m.group(1))
        if not abbr:
            continue
        paras = re.findall(P, m.group(2))
        if m.group(0).count("§§") and re.search(r"\d\s*[-–]\s*\d", m.group(2)) and len(paras) == 2:
            pass  # interval "§§ 1-3": vi gemmer kun endepunkterne (antagelse)
        ms = STK_RE.match(text[m.end() : m.end() + 40]) if len(paras) == 1 else None
        for para in paras:
            para = re.sub(r"\s+", "", para)
            para = re.sub(r"(\d)([A-Za-zæøåÆØÅ])$", r"\1 \2", para).upper()
            add(
                "law",
                f"{abbr} § {para}",
                "text",
                law_abbr=abbr,
                para=para,
                stk=norm_ws(ms.group(1)) if ms else None,
            )


# ---------------------------------------------------------------- files
def load_toc(path: Path):
    """Indholdsfortegnelsen: <a href="#i2177780">C.I.4.1.1 Regel</a> -> oid-map."""
    doc = lxml.html.parse(str(path)).getroot()
    oid2sec, sec2oid = {}, {}
    for a in doc.xpath('//a[starts-with(@href,"#i")]'):
        oid = a.get("href")[2:]
        if not oid.isdigit():
            continue
        m = SEC_NR_RE.match(norm_ws(a.text_content()))
        if m:
            oid2sec[int(oid)] = m.group(1)
            sec2oid.setdefault(m.group(1), int(oid))
    return oid2sec, sec2oid


def load_law_abbrs(path: Path):
    doc = lxml.html.parse(str(path)).getroot()
    out = []
    for tr in doc.xpath("//tr"):
        tds = [norm_ws(td.text_content()) for td in tr if td.tag in ("td", "th")]
        if (
            len(tds) == 2
            and tds[0]
            and tds[0]
            not in ("-", "Forkortelser", "Version", "Resumé", "Tryksted", "Dokument type")
        ):
            out.append((tds[0], tds[1]))
    return out


def parse_main_file(path: Path, oid2sec, sec2oid, law_abbrs, warnings):
    doc = lxml.html.parse(str(path)).getroot()
    body = doc.body
    sections = []
    docmeta = {"file": path.name, "kolofon": {}, "intro": []}
    cur = None
    synthetic = 0
    for ch in body:
        if not isinstance(ch.tag, str):
            continue
        cls = ch.get("class") or ""
        if "captionText" in cls:
            lvl = int(re.search(r"captionText(\d+)", cls).group(1))
            cap = norm_ws(ch.text_content())
            m = SEC_NR_RE.match(cap)
            if m:
                nr, title = m.group(1), m.group(2).strip()
                if cap.split(" ", 1)[0].endswith("."):
                    warnings.append(
                        f"{path.name}: ekstra punktum i overskrift '{cap[:60]}' -> {nr}"
                    )
            else:
                synthetic += 1
                nr, title = f"OM.{synthetic}" if lvl > 1 else "OM", cap
            if m and lvl != nr.count("."):
                warnings.append(f"{path.name}: niveau {lvl} passer ikke med nummer {nr}")
            cur = {"nr": nr, "title": title, "level": lvl, "nodes": [], "caption": cap}
            sections.append(cur)
        elif "kolofon" in cls:
            for tr in ch.xpath(".//table[@class='kolofon']//tr"):
                tds = [norm_ws(td.text_content()) for td in tr.xpath("./td")]
                if len(tds) == 2:
                    docmeta["kolofon"][tds[0]] = tds[1]
        elif "pair" in cls:
            parts = ch.xpath("./div")
            name = norm_ws(parts[0].text_content()) if parts else ""
            txt = html_to_text(parts[1:]) if len(parts) > 1 else ""
            docmeta["intro"].append({"name": name, "text": txt})
        elif ch.tag in ("img", "hr"):
            continue
        elif cur is not None:
            cur["nodes"].append(ch)
        else:
            warnings.append(
                f"{path.name}: indhold før første overskrift ignoreret ({ch.tag}.{cls[:20]})"
            )
    return doc, sections, docmeta


# ---------------------------------------------------------------- schema
SCHEMA = """
PRAGMA journal_mode=OFF;
PRAGMA synchronous=OFF;
DROP TABLE IF EXISTS documents;
DROP TABLE IF EXISTS sections;
DROP TABLE IF EXISTS section_html;
DROP TABLE IF EXISTS refs;
DROP TABLE IF EXISTS law_abbr;
DROP TABLE IF EXISTS sections_fts;
CREATE TABLE documents (
  doc TEXT PRIMARY KEY,          -- 'C.I', 'OM'
  title TEXT, file TEXT, version TEXT,
  meta_json TEXT                 -- kolofon + Indledning/Hvad er nyt/Tema
);
CREATE TABLE sections (
  id TEXT PRIMARY KEY,           -- afsnitsnummer, fx 'C.I.4.1.1'
  oid INTEGER,                   -- skat.dk oid fra indholdsfortegnelsen
  doc TEXT NOT NULL,
  ord INTEGER NOT NULL,          -- global rækkefølge
  level INTEGER NOT NULL,        -- captionTextN
  title TEXT NOT NULL,
  parent_id TEXT,
  path TEXT NOT NULL,            -- 'C.I > C.I.4 > C.I.4.1 > C.I.4.1.1'
  breadcrumb TEXT NOT NULL,      -- titler langs stien
  n_children INTEGER DEFAULT 0,
  text TEXT NOT NULL,            -- ren tekst (markdown-agtig)
  chars INTEGER NOT NULL,
  content_chars INTEGER NOT NULL,-- tegn uden 'Indhold'-listen (navigationsstøj)
  toc_only INTEGER NOT NULL,     -- 1 = kun navigationsliste/se også
  subheads TEXT                  -- JSON-liste over ###-underoverskrifter
);
CREATE INDEX sections_parent ON sections(parent_id);
CREATE INDEX sections_oid ON sections(oid);
CREATE TABLE section_html (id TEXT PRIMARY KEY, html_z BLOB);  -- zlib-komprimeret rå HTML
CREATE TABLE refs (
  section_id TEXT NOT NULL,
  kind TEXT NOT NULL,            -- internal | law | law_doc | skm | eu_case | eu_law | decision_other | skat_doc | external
  target TEXT NOT NULL,          -- normaliseret: 'C.A.1', 'LL § 3', 'SKM2025.606.LSR', 'C-123/45'
  source TEXT NOT NULL,          -- link | text
  n INTEGER NOT NULL,            -- antal forekomster i afsnittet
  law_abbr TEXT, para TEXT, stk TEXT, eli TEXT, oid INTEGER, url TEXT, text TEXT
);
CREATE INDEX refs_sec ON refs(section_id);
CREATE INDEX refs_target ON refs(kind, target);
CREATE TABLE law_abbr (abbr TEXT, name TEXT);
CREATE INDEX law_abbr_abbr ON law_abbr(abbr);
"""

FTS = """
CREATE VIRTUAL TABLE sections_fts USING fts5(
  id UNINDEXED, title, breadcrumb, text,
  tokenize = "unicode61 remove_diacritics 0 tokenchars '.§-'"
);
INSERT INTO sections_fts(id, title, breadcrumb, text)
  SELECT id, title, breadcrumb, text FROM sections WHERE toc_only = 0;
"""


NAV_LINE_RE = re.compile(r"^\s*- .*\(\s*[A-I]\.[A-Z](?:\.\d+)*\s*\)\.?\s*$")
NAV_INTRO_RE = re.compile(r"^(Dette )?[Aa]fsnittet indeholder( følgende)?( underafsnit)?:?\s*$")


def content_without_toc(text: str) -> str:
    """Fjern navigationslisten under '### Indhold' (linjer '- titel (C.I.4.1.1)').
    'Indhold' bruges også som almindelig overskrift for brødtekst, så kun
    nav-linjerne fjernes, og overskriften kun hvis blokken bliver tom."""

    def strip_block(m):
        body = [
            l
            for l in m.group(1).split("\n")
            if not NAV_LINE_RE.match(l) and not NAV_INTRO_RE.match(l.strip())
        ]
        body = "\n".join(body).strip()
        return f"### Indhold\n\n{body}\n" if body else ""

    out = re.sub(r"### Indhold\n(.*?)(?=\n### |\Z)", strip_block, text, flags=re.S)
    return BLANKS_RE.sub("\n\n", out).strip()


def fix_hierarchy(con, warnings):
    """Efterbehandling: forælder = længste eksisterende nummer-præfiks (nummeret
    vinder over rækkefølgen i kilden). Sti og breadcrumb genberegnes."""
    rows = con.execute("SELECT id, parent_id, title FROM sections").fetchall()
    ids = {r[0]: r for r in rows}
    parent = {}
    for sid, pid, _ in rows:
        if sid.startswith("OM") or "." not in sid[2:]:
            parent[sid] = pid
            continue
        pre = sid.rsplit(".", 1)[0]
        while pre not in ids and pre.count(".") >= 2:
            pre = pre.rsplit(".", 1)[0]
        np_ = pre if pre in ids else pid
        if np_ != pid:
            warnings.append(f"forælder for {sid} rettet fra {pid} til {np_}")
        parent[sid] = np_
    upd = []
    for sid in ids:
        chain, cur = [], sid
        while cur and len(chain) < 20:
            chain.append(cur)
            cur = parent.get(cur)
        chain.reverse()
        upd.append(
            (
                parent[sid],
                " > ".join(chain),
                " > ".join(
                    f"{c} {ids[c][2]}" if not c.startswith("OM") else ids[c][2] for c in chain
                ),
                sid,
            )
        )
    con.executemany("UPDATE sections SET parent_id=?, path=?, breadcrumb=? WHERE id=?", upd)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", default="/mnt/project-files/DJV-HTML")
    ap.add_argument("--db", default="djv.sqlite")
    ap.add_argument("--only", help="kun filer der starter med dette præfiks (fx 'C.I')")
    ap.add_argument("--no-html", action="store_true", help="gem ikke rå HTML")
    args = ap.parse_args(argv)

    src = Path(args.src)
    t0 = time.time()
    warnings: list[str] = []
    toc = next(src.glob("Indholdsfortegnelse*.html"))
    oid2sec, sec2oid = load_toc(toc)
    abbrs = load_law_abbrs(src / "Lovforkortelser mv.html")
    global LAWS
    LAWS = LawNames(abbrs)
    law_abbr_set = LAWS.abbrs
    print(f"TOC: {len(oid2sec)} oid'er, {len(abbrs)} lovforkortelser ({time.time() - t0:.1f}s)")

    files = sorted(
        p
        for p in src.glob("*.html")
        if re.match(r"^[A-I]\.[A-Z] ", p.name) or p.name.startswith("Om Den")
    )
    if args.only:
        files = [p for p in files if p.name.startswith(args.only)]

    con = sqlite3.connect(args.db)
    con.executescript(SCHEMA)
    con.executemany("INSERT INTO law_abbr VALUES (?,?)", abbrs)

    ord_ = 0
    seen = set()
    for f in files:
        t1 = time.time()
        _, secs, meta = parse_main_file(f, oid2sec, sec2oid, law_abbr_set, warnings)
        doc_code = secs[0]["nr"] if secs else f.stem
        con.execute(
            "INSERT INTO documents VALUES (?,?,?,?,?)",
            (
                doc_code,
                secs[0]["title"] if secs else f.stem,
                f.name,
                meta["kolofon"].get("Version"),
                json.dumps(meta, ensure_ascii=False),
            ),
        )
        stack: list[dict] = []
        chains: dict[str, list] = {}
        rows, ref_rows, html_rows = [], [], []
        for s in secs:
            nr = s["nr"]
            if nr in seen:
                warnings.append(f"{f.name}: dublet afsnitsnummer {nr}")
                nr = f"{nr}#{ord_}"
            seen.add(nr)
            # forælder = nærmeste foregående afsnit med lavere niveau ...
            while stack and stack[-1]["level"] >= s["level"]:
                stack.pop()
            parent = stack[-1] if stack else None
            if parent and not nr.startswith("OM") and not nr.startswith(parent["nr"] + "."):
                # ... men nummeret vinder, hvis rækkefølgen i kilden er forkert
                pre = nr.rsplit(".", 1)[0]
                while pre.count(".") >= 1 and pre not in chains:
                    pre = pre.rsplit(".", 1)[0]
                warnings.append(
                    f"{f.name}: {nr} står under {parent['nr']} i kilden; forælder sat til {pre} efter nummer"
                )
                stack = list(chains.get(pre, stack))
            stack.append({"nr": nr, "level": s["level"], "title": s["title"]})
            chains[nr] = list(stack)
            path = " > ".join(x["nr"] for x in stack)
            crumb = " > ".join(f"{x['nr']} {x['title']}" for x in stack)
            text = html_to_text(s["nodes"])
            content = content_without_toc(text)
            non_nav = re.sub(r"### Se også\n.*?(?=\n### |\Z)", "", content, flags=re.S).strip()
            toc_only = 1 if len(non_nav) < 40 and "### Indhold" in text else 0
            subheads = re.findall(r"^### (.+)$", text, flags=re.M)
            refs, add = extract_refs(s["nodes"], oid2sec, law_abbr_set)
            extract_text_refs(content, add, law_abbr_set)
            rows.append(
                (
                    nr,
                    sec2oid.get(nr),
                    doc_code,
                    ord_,
                    s["level"],
                    s["title"],
                    parent["nr"] if parent else None,
                    path,
                    crumb,
                    0,
                    text,
                    len(text),
                    len(content),
                    toc_only,
                    json.dumps(subheads, ensure_ascii=False),
                )
            )
            for r in refs.values():
                if r["kind"] == "internal" and r["target"] == nr:
                    continue  # selvreference
                ref_rows.append(
                    (
                        nr,
                        r["kind"],
                        r["target"],
                        r["source"],
                        r["n"],
                        r.get("law_abbr"),
                        r.get("para"),
                        r.get("stk"),
                        r.get("eli"),
                        r.get("oid"),
                        r.get("url"),
                        r.get("text"),
                    )
                )
            if not args.no_html:
                html = b"".join(etree.tostring(n, encoding="utf-8") for n in s["nodes"])
                html_rows.append((nr, zlib.compress(html, 6)))
            ord_ += 1
        con.executemany("INSERT INTO sections VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
        con.executemany("INSERT INTO refs VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", ref_rows)
        con.executemany("INSERT INTO section_html VALUES (?,?)", html_rows)
        print(
            f"{f.name[:45]:45s} {len(secs):5d} afsnit {len(ref_rows):6d} refs  {time.time() - t1:5.1f}s"
        )

    fix_hierarchy(con, warnings)
    con.execute("""UPDATE sections SET n_children =
                   (SELECT COUNT(*) FROM sections c WHERE c.parent_id = sections.id)""")
    con.executescript(FTS)
    con.commit()
    con.execute("VACUUM")
    con.close()
    print(f"Færdig på {time.time() - t0:.1f}s. Advarsler: {len(warnings)}")
    for w in warnings[:50]:
        print("  !", w)
    return warnings


if __name__ == "__main__":
    main()
