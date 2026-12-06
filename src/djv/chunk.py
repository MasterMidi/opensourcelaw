#!/usr/bin/env python3
"""DJV-chunker, version 0.1.

Læser DJV HTML-eksporterne og skriver chunks som JSONL.

Regler (se README.md for begrundelser og antagelser):
  1. Én chunk pr. afsnit (captionText-overskrift), hvis afsnittets tekst er kort nok.
  2. Lange afsnit deles ved underoverskrifter (h1-h4: Regel, Bemærk, Eksempel ...),
     og en underblok der stadig er for lang deles ved afsnitsgrænser (<p>, <li>).
  3. Afgørelsestabeller (header med "...i stikord") bliver til én chunk pr. række,
     med SKM-nr., instans (fx "Landsskatteretten") og linktitel som metadata.
  4. "Indhold"-lister springes over. "Se også" bliver metadata (related), ikke tekst.
  5. Andre tabeller gengives som tekst med " | " mellem celler; store tabeller deles
     rækkevis med kolonneoverskriften gentaget.

Brug:  python3 chunker.py <html-mappe> <output.jsonl>
"""

import html as htmlmod
import json
import re
import sys
from collections import Counter
from pathlib import Path

from lxml import html as LH

# ---- størrelser (tegn; ~4 tegn pr. token for dansk juridisk tekst, se README) ----
MAX_CHARS = 3200  # ~800 tokens: over dette deles et afsnit/underblok
TARGET_CHARS = 2000  # ved paragrafdeling pakkes stykker op til ca. dette
MIN_CHARS = 300  # små naboblokke slås sammen til de når dette
TABLE_ROW_MAX = 3200  # en enkelt afgørelsesrække over dette deles i dele

CAPTION_RE = re.compile(r'<div class="captionText captionText(\d+)"[^>]*>(.*?)</div>', re.S)
NR_RE = re.compile(r"^([A-I]\.[A-Z](?:\.\d+)*)\.?\s+(.*)$")
SKM_RE = re.compile(r"\bSKM\s?\d{4}\.\d+\.[A-ZÆØÅ]+\b")
EUC_RE = re.compile(r"\b[CT]-\d{1,4}/\d{2}\b")
REF_LABEL_RE = re.compile(r"[A-Za-zÆØÅæøå]{2}")
LINK_TARGET_RE = re.compile(r"^Linket dirigerer dig til:\s*([A-I]\.[A-Z](?:\.\d+)*)\.?\s")
WS_RE = re.compile(r"[ \t\r\f\v ​]+")

# "Skemaet viser relevante afgørelser på området:" står foran hver afgørelsestabel
BOILERPLATE_RE = re.compile(r"^►?\s*(dette )?skema(et)? vise?r? .{0,40}på området", re.I)
SKIP_HEADINGS = {"indhold"}
NAV_RE = re.compile(
    r"^((afsnittet|dette afsnit|afsnit \S+)( \S+)? (indeholder|omfatter)[^.]{0,60}:?\s*|indhold:?)$",
    re.I,
)
# navigationspunkter af typen "Indledning (A.B.1.2.8.6.1)"
NAV_ITEM_RE = re.compile(r"^.{0,150}\(\s*[A-I]\.[A-Z](\.\d+)+\s*\)\.?$")
BLOCK_TAGS = {
    "p",
    "ul",
    "ol",
    "table",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "div",
    "blockquote",
    "pre",
}


def norm(s):
    s = WS_RE.sub(" ", s or "")
    s = re.sub(r" *\n *", "\n", s)
    s = re.sub(r"\n{3,}", "\n\n", s)
    return s.strip()


def text_of(el):
    # HTML-kildens linjeskift er bløde ombrydninger: saml al whitespace til ét mellemrum
    return re.sub(r"\s+", " ", (el.text_content() or "").replace("\u00a0", " ")).strip()


# ------------------------------------------------------------------ links
def empty_links():
    return {
        "sections": set(),
        "skm": set(),
        "laws": set(),
        "eu": set(),
        "refs": {},
    }  # refs: ordnet mængde (dict)


def ref_label(txt, href):
    """Linktekst → etiket til `refs`, når linket peger på en SKM-afgørelse (info.skat.dk) eller
    en lov/bekendtgørelse (Retsinformation). Andet giver None. URL'en tages fra eksporten."""
    if not href.startswith("https://"):
        return None
    if "info.skat.dk" in href:
        m = SKM_RE.search(txt)
        return m.group(0).replace(" ", "") if m else None
    if "retsinformation.dk" in href:
        # "2" i "KSL §§ 1 eller 2" og lignende uden bogstaver siger intet alene
        if REF_LABEL_RE.search(txt) and len(txt) <= 80:
            return txt.rstrip(" ,.")
    return None


def collect_links(el):
    """Returnér henvisninger fra et element: interne afsnit, love, SKM, EU og `refs`
    (etiket, URL) til de SKM-afgørelser og love, der linkes til."""
    out = empty_links()
    for a in el.iter("a"):
        href = (a.get("href") or "").strip()
        title = a.get("title") or ""
        txt = norm(a.text_content())
        m = LINK_TARGET_RE.match(title)
        if m:
            out["sections"].add(m.group(1))
        if "retsinformation.dk" in href:
            out["laws"].add(href.split("retsinformation.dk")[-1])
        label = ref_label(txt, href)
        if label:
            out["refs"][(label, href)] = None
        if "eur-lex" in href or "curia" in href:
            out["eu"].add(txt[:60])
    t = el.text_content()
    out["skm"].update(s.replace(" ", "") for s in SKM_RE.findall(t))
    out["eu"].update(EUC_RE.findall(t))
    return out


def merge_links(dst, src):
    for k in dst:
        dst[k] |= src[k]


def refs_json(pairs):
    """Ordnede (etiket, URL)-par → liste af [etiket, URL] i tekstens rækkefølge.

    Samme etiket kan pege på flere love (fx gældende og tidligere "LL § 3"); rækkefølgen
    afgør, hvilken forekomst i teksten der får hvilken URL (serverens `link_text`).
    """
    return [[label, url] for label, url in pairs]


def links_json(l):
    out = {k: sorted(v) for k, v in l.items() if v and k != "refs"}
    if l.get("refs"):
        out["refs"] = refs_json(l["refs"])
    return out


# ------------------------------------------------------------------ tabeller
def table_rows(tbl):
    rows = []
    for tr in tbl.xpath("./tr|./thead/tr|./tbody/tr|./tfoot/tr"):  # ikke indlejrede tabeller
        cells = [c for c in tr if c.tag in ("td", "th")]
        rows.append(cells)
    return rows


def is_layout_table(tbl, rows):
    """Tabeller brugt som layout-ramme om almindelig tekst (fx class=frameTable,
    én stor celle, eller celler med overskrifter/indlejrede tabeller)."""
    if "frameTable" in (tbl.get("class") or ""):
        return True
    if len(rows) <= 1:
        return True
    for r in rows:
        for c in r:
            if c.xpath(".//h1|.//h2|.//h3|.//h4|.//table"):
                return True
    return False


def is_decision_table(rows):
    if not rows:
        return False
    head = " ".join(text_of(c).lower() for c in rows[0])
    return "stikord" in head


def row_text(cells):
    return " | ".join(text_of(c) for c in cells)


def table_to_text(rows):
    return "\n".join(row_text(r) for r in rows if any(text_of(c) for c in r))


# ------------------------------------------------------------------ blokke
class Block:
    """En underblok af et afsnit: (overskrift, tekststykker, links)."""

    def __init__(self, heading):
        self.heading = heading
        self.parts = []  # liste af (tekst, links)
        self.kind = "text"

    def add(self, txt, links):
        if txt:
            self.parts.append((txt, links))

    @property
    def chars(self):
        return sum(len(t) for t, _ in self.parts)


def walk_body(root, ctx):
    """Gå afsnittets krop igennem og producér blokke + afgørelsesrækker."""
    blocks = [Block(None)]
    decision_rows = []
    related = empty_links()
    skipped = {"indhold_chars": 0, "se_ogsaa_chars": 0}

    def cur():
        return blocks[-1]

    def skip_state():
        h = (cur().heading or "").lower().strip(" :")
        if h in SKIP_HEADINGS:
            return "indhold"
        if h.startswith("se også") or h.startswith("se endvidere"):
            return "se_ogsaa"
        return None

    def add(txt, links, el=None, is_list=False):
        """Tilføj tekst til aktuel blok, medmindre det er navigation (Indhold/Se også)."""
        st = skip_state()
        if (
            st == "indhold" and (is_list or NAV_RE.match(txt) or len(txt) < 40)
        ) or NAV_ITEM_RE.match(txt):
            # Indhold: spring navigationslister over, men behold løbende tekst
            # ("Dette afsnit beskriver ..." og i nogle afsnit egentlig regeltekst)
            skipped["indhold_chars"] += len(txt)
        elif st == "se_ogsaa":
            skipped["se_ogsaa_chars"] += len(txt)
            if el is not None:
                merge_links(related, collect_links(el))
        elif txt and not (len(txt) < 120 and BOILERPLATE_RE.match(txt)):
            cur().add(txt, links)

    def visit(el):
        if not isinstance(el.tag, str):  # kommentarer, processing instructions
            return
        tag = el.tag
        if tag in ("h1", "h2", "h3", "h4", "h5", "h6"):
            blocks.append(Block(text_of(el)))
            return
        # beholdere (Word-kopierede afsnit pakker overskrifter ind i <div>): gå ned i dem,
        # så en overskrift længere nede kan afslutte en Indhold-/Se også-blok
        if tag == "div" or (
            tag in ("body", "span")
            and any(isinstance(c.tag, str) and c.tag in BLOCK_TAGS for c in el)
        ):
            if el.text and el.text.strip():
                add(re.sub(r"\s+", " ", el.text).strip(), None)
            for c in el:
                visit(c)
                if c.tail and c.tail.strip():
                    add(re.sub(r"\s+", " ", c.tail).strip(), None)
            return
        if skip_state() == "se_ogsaa":
            add(text_of(el), None, el)
            return
        if tag == "table":
            rows = table_rows(el)
            if is_layout_table(el, rows):
                for r in rows:
                    for c in r:
                        c.tag = "div"
                        visit(c)
                return
            if is_decision_table(rows):
                handle_decision_table(rows, cur().heading)
            else:
                handle_plain_table(el, rows)
            return
        if tag in ("ul", "ol"):
            # kun top-niveau li (indlejrede lister kommer med i li'ens tekst)
            items = ["- " + text_of(li) for li in el if li.tag == "li" and text_of(li)]
            add("\n".join(items), collect_links(el), el, is_list=True)
            return
        add(text_of(el), collect_links(el))

    def handle_plain_table(el, rows):
        txt = table_to_text(rows)
        if len(txt) <= MAX_CHARS:
            cur().add(txt, collect_links(el))
            return
        # stor tabel: egen blok, rækker pakkes med header gentaget
        b = Block(cur().heading)
        b.kind = "table"
        header = row_text(rows[0]) if rows else ""
        b.header = header
        for r in rows[1:]:
            rt = row_text(r)
            if rt.strip(" |"):
                lk = empty_links()
                for c in r:
                    merge_links(lk, collect_links(c))
                b.add(rt, lk)
        blocks.append(b)
        blocks.append(Block(b.heading))  # tekst efter tabellen

    def handle_decision_table(rows, heading):
        header = [text_of(c) for c in rows[0]]
        group = None
        for r in rows[1:]:
            texts = [text_of(c) for c in r]
            if not any(texts):
                continue
            # grupperække: én celle (colspan) med fx "Landsskatteretten"
            nonempty = [t for t in texts if t]
            has_link = any(True for c in r for _ in c.iter("a"))
            if len(r) == 1 or (
                len(nonempty) == 1 and not has_link and not SKM_RE.search(nonempty[0])
            ):
                group = next(t for t in texts if t)
                continue
            # forskudte rækker: tom første celle og henvisningen i anden celle
            cells = list(r)
            while len(cells) > 2 and not text_of(cells[0]):
                cells = cells[1:]
            texts = [text_of(c) for c in cells]
            ref_cell = cells[0]
            ref = texts[0]
            stik = texts[1] if len(texts) > 1 else ""
            kom = " ".join(texts[2:]).strip() if len(texts) > 2 else ""
            titles = [a.get("title", "") for a in ref_cell.iter("a")]
            titles = [t.replace("Linket dirigerer dig til:", "").strip() for t in titles if t]
            lk = empty_links()
            for c in r:
                merge_links(lk, collect_links(c))
            decision_rows.append(
                {
                    "ref": ref,
                    "stikord": stik,
                    "kommentar": kom,
                    "instans": group,
                    "link_title": "; ".join(titles),
                    "table_heading": heading,
                    "header": header,
                    "links": lk,
                }
            )

    visit(root)
    return blocks, decision_rows, related, skipped


INSTANS_MAP = [  # (mønster, kanonisk navn) – første match vinder
    (r"ombudsm|\bfob\b", "Folketingets Ombudsmand"),
    (r"styresignal|skm-meddelelse", "Skatteforvaltningen"),
    (r"\beu\b|ef-domstol|eu-domstol|eu-dom", "EU-Domstolen"),
    (r"højesteret", "Højesteret"),
    (r"landsret|\bølr\b|\bvlr\b", "Landsret"),
    (r"byret", "Byret"),
    (r"landss?katteret|skatteankestyrelsen|momsnævn|told- og skatteretten", "Landsskatteretten"),
    (r"skatterådet|skatteråd", "Skatterådet"),
    (r"ligningsråd", "Ligningsrådet"),
    (r"skatteankenævn|vurderingsankenævn|motorankenævn|ankenævn", "Ankenævn"),
    (
        r"skattestyrelsen|skatteforvaltning|skat\b|told- og skattestyrelsen|toldstyrelsen"
        r"|gældsstyrelsen|vurderingsstyrelsen|motorstyrelsen",
        "Skatteforvaltningen",
    ),
    (r"skatteministeriet|departement", "Skatteministeriet"),
]


SKM_SUFFIX = {
    "HR": "Højesteret",
    "ØLR": "Landsret",
    "VLR": "Landsret",
    "BR": "Byret",
    "LSR": "Landsskatteretten",
    "SR": "Skatterådet",
    "LR": "Ligningsrådet",
    "EU": "EU-Domstolen",
    "SKAT": "Skatteforvaltningen",
    "DEP": "Skatteministeriet",
}


def norm_instans(raw, ref=""):
    """Kanonisk instans: SKM-nummerets suffiks vinder, ellers tabellens grupperække."""
    m = re.search(r"SKM\s?\d{4}\.\d+\.([A-ZÆØÅ]+)", ref or "")
    if m and m.group(1) in SKM_SUFFIX:
        return SKM_SUFFIX[m.group(1)]
    if not raw:
        return None
    r = raw.lower()
    for pat, name in INSTANS_MAP:
        if re.search(pat, r):
            return name
    return "Andet"


# ------------------------------------------------------------------ pakning
def split_parts(parts, target, hard):
    """Pak (tekst, links)-stykker i grupper på ca. target tegn; del for lange stykker."""
    out, buf, n = [], [], 0
    for txt, lk in parts:
        pieces = [txt]
        if len(txt) > hard:  # meget langt enkeltstykke: del ved sætningsgrænse
            pieces, s = [], txt
            while len(s) > hard:
                cut = s.rfind(". ", 0, target)
                cut = cut + 1 if cut > target // 2 else target
                pieces.append(s[:cut].strip())
                s = s[cut:].strip()
            if s:
                pieces.append(s)
        for p in pieces:
            if buf and n + len(p) > target:
                out.append(buf)
                buf, n = [], 0
            buf.append((p, lk))
            n += len(p) + 2
    if buf:
        out.append(buf)
    return out


def join_parts(parts):
    txt = "\n\n".join(t for t, _ in parts)
    lk = empty_links()
    for _, l in parts:
        if l:
            merge_links(lk, l)
    return txt, lk


# ------------------------------------------------------------------ afsnit
def parse_file(path):
    s = path.read_text(encoding="utf-8")
    caps = list(CAPTION_RE.finditer(s))
    sections = []
    for i, m in enumerate(caps):
        level = int(m.group(1))
        # en lang overskrift kan være brudt over flere linjer i HTML'en; uden samling
        # matcher NR_RE ikke, og afsnitsnummeret gik tabt (129 afsnit i DJV 2026-2)
        caption = " ".join(htmlmod.unescape(re.sub(r"<[^>]+>", "", m.group(2))).split())
        mm = NR_RE.match(caption)
        nr, title = (mm.group(1), mm.group(2)) if mm else (None, caption)
        body = s[m.end() : caps[i + 1].start() if i + 1 < len(caps) else len(s)]
        sections.append(
            {"level": level, "nr": nr, "title": title, "caption": caption, "body": body}
        )
    return sections


def strip_front_matter(body):
    """Fjern kolofon-tabellen. 'pair'-blokke (Indledning/Hvad er nyt) beholdes som tekst."""
    body = re.sub(
        r'<div[^>]*class="[^"]*kolofon[^"]*"[^>]*>.*?<hr class="LineDelimiter">',
        "",
        body,
        flags=re.S,
    )
    return body


def chunk_section(sec, titles, source_file, stats, has_children=False, url=None):
    nr = sec["nr"] or sec["caption"]
    # breadcrumb: forfædre via nummerpræfikser
    crumbs = []
    if sec["nr"]:
        p = sec["nr"].split(".")
        for k in range(2, len(p) + 1):
            pre = ".".join(p[:k])
            if pre in titles:
                crumbs.append(f"{pre} {titles[pre]}")
    breadcrumb = " > ".join(crumbs) or sec["caption"]

    body = strip_front_matter(sec["body"])
    if not body.strip():
        return []
    root = LH.fragment_fromstring(body, create_parent="div")
    # pair-blokke: "edge1" er etiket (Indledning, Hvad er nyt) -> gør til overskrift
    for e in root.xpath('.//div[contains(@class,"edge1")]'):
        e.tag = "h1"
    for e in root.xpath(".//script|.//style|.//img"):
        e.drop_tree()

    blocks, drows, related, skipped = walk_body(root, sec)
    stats["indhold_chars"] += skipped["indhold_chars"]
    stats["se_ogsaa_chars"] += skipped["se_ogsaa_chars"]

    base = {
        "section": nr,
        "title": sec["title"],
        "level": sec["level"],
        "breadcrumb": breadcrumb,
        "source": source_file,
        "related": links_json(related),
    }
    if url:
        base["url"] = url
    chunks = []

    def emit(kind, heading, text, links, extra=None, part=None):
        cid = f"{nr}#{len(chunks)}"
        # afgørelser: tabeloverskriften ("Oversigt over domme ...") tilføjer intet til embeddingen
        head = breadcrumb + (f" > {heading}" if heading and kind != "decision" else "")
        # role: DJV-tekst er primær; afgørelser er støttende (rangeres lavere, kan
        # senere kobles til en separat afgørelsesdatabase via decision_key)
        role = "support" if kind == "decision" else "primary"
        c = dict(
            base,
            id=cid,
            kind=kind,
            role=role,
            subheading=heading,
            text=text,
            embed_text=f"{head}\n\n{text}",
            links=links_json(links),
        )
        if extra:
            c.update(extra)
        chunks.append(c)

    # --- tekstblokke
    blocks = [b for b in blocks if b.parts]
    for b in blocks:
        if (b.heading or "").lower().strip(" :") in SKIP_HEADINGS:
            b.heading = None  # løbende tekst der stod under "Indhold"
    total = sum(b.chars for b in blocks if b.kind == "text")
    text_blocks = [b for b in blocks if b.kind == "text"]
    if text_blocks and total <= MAX_CHARS and all(b.kind == "text" for b in blocks):
        # hele afsnittet som én chunk; underoverskrifter bevares som linjer
        parts = []
        for b in text_blocks:
            if b.heading:
                parts.append((f"## {b.heading}", None))
            parts.extend(b.parts)
        txt, lk = join_parts(parts)
        # forældreafsnit med kun en kort beskrivelse ("Dette afsnit beskriver ...")
        kind = "overview" if has_children and len(txt) < 600 else "section"
        emit(kind, None, txt, lk)
    else:
        # del ved underoverskrifter; små naboblokke slås sammen
        pending = []  # liste af (heading, parts)

        def flush():
            if not pending:
                return
            heads = [h for h, _ in pending if h]
            parts = []
            for h, ps in pending:
                if h and len(pending) > 1:
                    parts.append((f"## {h}", None))
                parts.extend(ps)
            heading = " / ".join(dict.fromkeys(heads)) or None
            for grp in split_parts(parts, TARGET_CHARS, MAX_CHARS):
                txt, lk = join_parts(grp)
                emit("subsection", heading, txt, lk)
            pending.clear()

        for b in blocks:
            if b.kind == "table":
                flush()
                for grp in split_parts(b.parts, TARGET_CHARS, MAX_CHARS):
                    txt, lk = join_parts(grp)
                    emit("table", b.heading, b.header + "\n" + txt.replace("\n\n", "\n"), lk)
                continue
            pend_chars = sum(sum(len(t) for t, _ in ps) for _, ps in pending)
            if pending and (pend_chars >= MIN_CHARS or pend_chars + b.chars > MAX_CHARS):
                flush()
            pending.append((b.heading, b.parts))
        flush()

    # --- afgørelsesrækker
    for r in drows:
        lines = [f"Afgørelse: {r['ref']}"]
        inst = norm_instans(r["instans"], r["ref"])
        if inst:
            lines.append(f"Instans: {inst}")
        if r["link_title"]:
            lines.append(f"Emne: {r['link_title']}")
        lines.append(r["stikord"])
        if r["kommentar"]:
            lines.append(f"Kommentar: {r['kommentar']}")
        txt = "\n".join(lines)
        ref_clean = r["ref"].replace("►", "").replace("◄", "").strip()
        skms = sorted(set(s.replace(" ", "") for s in SKM_RE.findall(ref_clean)))
        extra = {
            "decision_ref": ref_clean,
            # stabil nøgle på tværs af afsnit og DJV-udgaver (til sammenfletning og afgørelses-DB)
            "decision_key": skms[0] if skms else re.sub(r"\s+", " ", ref_clean).upper(),
            "nyt": "►" in r["ref"],  # ►◄ markerer nyt/ændret i denne udgave
            "instans": norm_instans(r["instans"], r["ref"]),
            "instans_raw": (r["instans"] or "")[:120] or None,
            "decision_skm": sorted(set(SKM_RE.findall(r["ref"]))),
        }
        if len(txt) <= TABLE_ROW_MAX:
            emit("decision", r["table_heading"], txt, r["links"], extra)
        else:
            stats["decision_rows_split"] += 1
            # alt undtagen stikord og kommentar (Instans og Emne er valgfrie)
            head = "\n".join(x for x in lines if x.startswith(("Afgørelse:", "Instans:", "Emne:")))
            body_parts = [(p, None) for p in re.split(r"(?<=\.) (?=[A-ZÆØÅ])", r["stikord"])]
            for grp in split_parts(body_parts, TARGET_CHARS, MAX_CHARS):
                t, _ = join_parts(grp)
                emit(
                    "decision",
                    r["table_heading"],
                    head + "\n" + t.replace("\n\n", " "),
                    r["links"],
                    extra,
                )
    stats["decision_rows"] += len(drows)
    return chunks


CHK_RE = re.compile(r"info\.skat\.dk/data\.aspx\?oid=\d+&(?:amp;)?chk=(\d+)")


def section_urls(src, files):
    """Afsnitsnummer → info.skat.dk-URL. oid'en står i indholdsfortegnelsen (`#i<oid>`);
    `chk` er den værdi, eksportens egne links oftest bruger (samme udgave). Uden
    indholdsfortegnelse gives ingen URL'er."""
    from src.djv.parse import load_toc

    toc = next(iter(sorted(Path(src).glob("Indholdsfortegnelse*.html"))), None)
    if toc is None:
        print("ingen indholdsfortegnelse: chunks får ingen url", file=sys.stderr)
        return {}
    _, sec2oid = load_toc(toc)
    chk = Counter()
    for f in files:
        chk.update(CHK_RE.findall(f.read_text(encoding="utf-8")))
    q = f"&chk={chk.most_common(1)[0][0]}" if chk else ""
    return {nr: f"https://info.skat.dk/data.aspx?oid={oid}{q}" for nr, oid in sec2oid.items()}


def main(src, out):
    src = Path(src)
    files = sorted(
        p
        for p in src.glob("*.html")
        if re.match(r"^[A-I]\.[A-Z] ", p.name) or p.name.startswith("Om Den")
    )
    stats = {
        "indhold_chars": 0,
        "se_ogsaa_chars": 0,
        "decision_rows": 0,
        "decision_rows_split": 0,
        "sections": 0,
        "sections_without_chunks": 0,
    }
    urls = section_urls(src, files)
    n = 0
    seen: set[str] = set()
    # skriv til en midlertidig fil, så en fejl undervejs ikke efterlader en halv chunks.jsonl
    tmp = Path(f"{out}.tmp")
    with open(tmp, "w", encoding="utf-8") as fo:
        for f in files:
            secs = parse_file(f)
            titles = {s["nr"]: s["title"] for s in secs if s["nr"]}
            for sec in secs:
                stats["sections"] += 1
                kids = bool(sec["nr"]) and any(t.startswith(sec["nr"] + ".") for t in titles)
                ch = chunk_section(sec, titles, f.name, stats, kids, urls.get(sec["nr"]))
                if not ch:
                    stats["sections_without_chunks"] += 1
                for c in ch:
                    if c["id"] in seen:
                        # id'er er offentlige nøgler (CLAUDE.md); stop her frem for i `djv index`
                        fo.close()
                        tmp.unlink()
                        raise SystemExit(f"dobbelt chunk-id {c['id']!r} i {f.name}")
                    seen.add(c["id"])
                    fo.write(json.dumps(c, ensure_ascii=False) + "\n")
                    n += 1
            print(f"{f.name}: {len(secs)} afsnit", file=sys.stderr)
    tmp.replace(out)
    stats["chunks"] = n
    print(json.dumps(stats, indent=1), file=sys.stderr)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
