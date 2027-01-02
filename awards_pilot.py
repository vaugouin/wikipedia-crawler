"""Awards and nominations stated in the awards sections of movie and series pages: pilot.

T_WC_T2S_MOVIE_AWARD, _SERIE_AWARD, _PERSON_AWARD and the nomination tables come from Wikidata only
(P166 and P1411). Wikidata misses many of them: the English page of "Chicken for Linda!" lists ten
results (César, Lumière, Annecy, European Film Awards...), Wikidata holds two wins and one nomination.
Claude Haiku 5.5 reads the lead and the awards sections and returns one row per result; a script
matches each row to an award we already hold, through the link of the category (its Wikipedia page
has a Wikidata item, and T_WC_T2S_AWARD.ID_WIKIDATA is that item); an Opus judge grades a sample.

Unlike the other tasks, the awards sections are sent with their links kept: `[Best Animated
Film](César_Award_for_Best_Animated_Film)` is what names the category without ambiguity, where the
anchor alone ("Best Animated Film") names forty different awards.

Families (first column of the export): M English movie pages, F French movie pages, S English series
pages, T French series pages.

    # sample through the gate (doc/sql/sample-awards-pilot.sql), then:
    uv run --no-project python awards_pilot.py parse dumpdata/awards-pilot/export.txt
    uv run --no-project --with anthropic python awards_pilot.py run --env ../tmdb-movie-preprocess/.env
    uv run --no-project python awards_pilot.py report

Work files go to dumpdata/awards-pilot/ (git-ignored).
"""

import argparse
import base64
import json
import os
import re
import unicodedata
import zlib
from collections import Counter, defaultdict
from urllib.parse import unquote

import production_facts_pilot as pp

WORKDIR = os.path.join("dumpdata", "awards-pilot")
FILMS = os.path.join(WORKDIR, "films.jsonl")
REFERENCE = os.path.join(WORKDIR, "reference.json")
HAIKU = pp.MODELS["haiku-v2"]  # Haiku 5.5, adaptive thinking, effort high, as for the other facts
JUDGE = {"id": "claude-opus-5-5", "effort": "high", "max_tokens": 16000, "price": (4.00, 20.00)}
JUDGED = {"M": 40, "F": 15, "S": 15}
FAMILY_LANG = {"M": "en", "S": "en", "F": "fr", "T": "fr"}
FAMILY_KIND = {"M": "movie", "F": "movie", "S": "serie", "T": "serie"}
RESULTS = ["won", "nominated", "other"]

SYSTEM = """You read the awards sections of a film's or television series' English Wikipedia article (with its lead). Return every award result the text states for this work.

The sections are given as Markdown. A link is written [text](Target): the target is the title of the Wikipedia page it points to. Tables are given line by line, cells separated by "|".

General rules
- Explicit only. Every row needs a table line, a list item or a clause in the text that states the result. Never add a result from what you know about the work outside the text.
- Only results of this work and of the people rewarded for their work on it. An award the director or an actor won for another work gives no row. A result of a sequel, a remake or the source novel gives no row.
- For every row, give in "quote" the table line, the list item or the clause that states it, copied character for character with its links, without ellipsis and without correction.
- Many pages give an empty list. An empty list is a normal answer.

Results ("results"), one row per award, category, recipient group and result:
- award: the body, ceremony or festival that gives the prize, as the text writes it, without the link syntax ("César Awards", "Annecy International Animation Film Festival").
- award_link: the target of the link on the award when the text links it, copied exactly ("César_Awards"); an empty string when it is not linked.
- category: the category or the name of the prize, as written ("Best Animated Film", "Audience Award", "Palme d'Or"); an empty string when the text names none.
- category_link: the target of the link on the category when the text links it, copied exactly ("César_Award_for_Best_Animated_Film"); an empty string when it is not linked.
- ceremony_link: the target of the link on the date, the year or the edition of the ceremony when the text links it ("49th_César_Awards"); an empty string otherwise.
- year: the year of the ceremony or of the festival edition when the text gives it (the year of "23 February 2024" is 2024), else null. Not the release year of the work, unless the text gives no other year for this result and the result is from a festival of that year.
- recipients: the persons or companies the text names as rewarded or nominated in this row, as written, without the link syntax. An empty list when the row rewards the work itself (its title, or no name at all).
- result, one of:
  - won: the text says the prize was won, awarded or received ("Won", "Winner", a gold or first-place line).
  - nominated: the text says nominated, shortlisted for the final vote, or the result is pending.
  - other: any other outcome the text lists: runner-up, second or third place, finalist, special mention, honourable mention, official selection, in competition.
- result_text: the outcome as the text writes it ("Won", "Nominated", "Runner-up", "2nd place").
- A table line with several results gives one row per result. A cell that lists several recipients for one result gives one row with all of them in "recipients".
- A sentence saying the work was submitted or selected as a country's entry for an award, without being nominated, gives no row. A place on a critic's or a magazine's list of the best films gives no row, unless the text presents it as an award with a result.
- When the section only points to another page ("see List of accolades received by ...") and states no result, return an empty list."""

SYSTEM_FR = SYSTEM.replace(
    "You read the awards sections of a film's or television series' English Wikipedia article",
    "You read the awards sections of a film's or television series' French Wikipedia article"
).replace(
    "copied character for character with its links, without ellipsis and without correction.",
    "copied character for character in French with its links, without translation, without ellipsis and without correction."
) + """
- The text is in French. Write the award, the category and the recipients as the French text writes them; "result" keeps its English codes.

French wordings
- won: "Récompenses", "Lauréat", "Prix", "a remporté", "a obtenu", "a reçu".
- nominated: "Nominations", "Nommé", "en nomination pour", "en lice pour" when the list is the one of the nominees.
- other: "Sélections", "Sélection officielle", "en compétition", "hors compétition", "mention spéciale", "film d'ouverture".
- French pages often group the results under sub-headings or sub-lists "Récompenses", "Nominations" and "Sélections", one line per festival or ceremony ("César 2024 : Meilleur film d'animation"): the heading gives the result of every line below it.
- "César 2024" or "Festival de Cannes 2023" names the award and its year at once: award "César", year 2024."""

SCHEMA = {"type": "object", "properties": {"results": {"type": "array", "items": {
    "type": "object",
    "properties": {"award": {"type": "string"}, "award_link": {"type": "string"},
                   "category": {"type": "string"}, "category_link": {"type": "string"},
                   "ceremony_link": {"type": "string"},
                   "year": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
                   "recipients": {"type": "array", "items": {"type": "string"}},
                   "result": {"type": "string", "enum": RESULTS}, "result_text": {"type": "string"},
                   "quote": {"type": "string"}},
    "required": ["award", "award_link", "category", "category_link", "ceremony_link", "year", "recipients",
                 "result", "result_text", "quote"], "additionalProperties": False}}},
    "required": ["results"], "additionalProperties": False}

JUDGE_SYSTEM = """You check rows extracted from the awards sections of a film's or series' Wikipedia article. You receive the text, the rules the extractor followed, and a numbered list of rows with the line or clause each one quotes.

Grade every row against the text and the rules: correct (the text states this result for this work, and the award, the category, the year, the recipients and the result are right), wrong_detail (the result exists in the text and its outcome won/nominated/other is right, but the category, the year or the recipients are wrong or mixed with another line), or wrong (the text does not state it, the outcome is wrong, or the rules exclude it). Judge only from the text. Keep "reason" to a few words.
Then list in "missed" the results the rules call for that the list does not have, each with the award and category, and the line or clause that states it, copied word for word.

The extractor's rules follow.

"""
JUDGE_SCHEMA = {
    "type": "object",
    "properties": {
        "grades": {"type": "array", "items": {"type": "object", "properties": {
            "id": {"type": "integer"}, "verdict": {"type": "string", "enum": ["correct", "wrong_detail", "wrong"]},
            "reason": {"type": "string"}},
            "required": ["id", "verdict", "reason"], "additionalProperties": False}},
        "missed": {"type": "array", "items": {"type": "object", "properties": {
            "what": {"type": "string"}, "quote": {"type": "string"}},
            "required": ["what", "quote"], "additionalProperties": False}},
    },
    "required": ["grades", "missed"], "additionalProperties": False,
}


def system_of(fam):
    return SYSTEM_FR if FAMILY_LANG[fam] == "fr" else SYSTEM


def clean_awards(md):
    """Markdown of an awards section with its links kept: images and emphasis removed, runs of
    spaces and of empty lines reduced. The link targets are what the matching reads."""
    md = re.sub(r"!\[[^\]]*\]\((?:[^()]|\([^()]*\))*\)", "", md)
    md = md.replace("*", "")
    md = re.sub(r"[ \t]+", " ", md)
    return re.sub(r"\n{3,}", "\n\n", md).strip()


def b64(s):
    return base64.b64decode(s).decode("utf-8", "replace") if s else ""


def parse(path, films_path=None):
    """Export of doc/sql/sample-awards-pilot.sql to films.jsonl (the texts) and reference.json (the
    links of the awards sections, the awards and nominations we hold, and what Wikidata gives for
    the sampled works)."""
    films_path = films_path or FILMS
    cell = r" *([^|]*?) *"
    text_row = re.compile(r"^\| ([MFST]) +\| (Q\d+) +\| +(\d+) \| +(\d+) \| ([A-Za-z0-9+/=]*) *\| ([A-Za-z0-9+/=]+) *\|$")
    link_row = re.compile(r"^\| L([MFST]) +\| (Q\d+) +\|" + cell + r"\|" + cell + r"\|" + cell + r"\|$")
    award_row = re.compile(r"^\| (AW|NO) +\|" + cell + r"\|" + cell + r"\|" + cell + r"\|" + cell + r"\|" + cell + r"\|$")
    held_row = re.compile(r"^\| H([A-Z]{2}) +\| (Q\d+) +\|" + cell + r"\|" + cell + r"\|$")
    sections = defaultdict(lambda: {"title": "", "pieces": {}})
    links = defaultdict(dict)
    ref = {"award": {}, "nomination": {}, "held": defaultdict(list)}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.rstrip("\n")
            m = text_row.match(line)
            if m:
                fam, qid, order, n, title, piece = m.groups()
                sec = sections[(fam, qid, int(order))]
                sec["pieces"][int(n)] = piece
                if title:
                    sec["title"] = b64(title)
                continue
            m = link_row.match(line)
            if m:
                fam, qid, target, final, target_qid = m.groups()
                for t in (b64(target), b64(final)):
                    if t and target_qid.startswith("Q"):
                        links[f"{fam}-{qid}"][link_key(t)] = target_qid
                continue
            m = award_row.match(line)
            if m:
                kind, ident, qid, name, name_fr, parent = m.groups()
                ref["award" if kind == "AW" else "nomination"][qid] = {
                    "id": int(ident), "name": b64(name), "name_fr": b64(name_fr),
                    "parent": int(parent) if parent.isdigit() else None}
                continue
            m = held_row.match(line)
            if m:
                kind, qid, award_qid, year = m.groups()
                ref["held"][qid].append({"kind": kind, "award": award_qid, "year": int(year) if year.isdigit() else None})
    films = defaultdict(list)
    for (fam, qid, order), sec in sorted(sections.items()):
        raw = base64.b64decode("".join(p for _, p in sorted(sec["pieces"].items()))).decode("utf-8", "replace")
        if order == 1:
            text = pp.clean(raw)
            if FAMILY_LANG[fam] == "fr":
                from production_facts_run import strip_infobox_fr
                text = strip_infobox_fr(text)
        else:
            text = clean_awards(raw)
        films[(fam, qid)].append({"order": order, "title": sec["title"], "text": text})
    os.makedirs(os.path.dirname(films_path), exist_ok=True)
    kept = Counter()
    with open(films_path, "w", encoding="utf-8") as out:
        for (fam, qid), secs in sorted(films.items()):
            if any(s["order"] != 1 and s["text"] for s in secs):
                kept[fam] += 1
                out.write(json.dumps({"fam": fam, "qid": qid, "sections": secs}, ensure_ascii=False) + "\n")
    ref["links"] = links
    with open(REFERENCE, "w", encoding="utf-8") as out:
        json.dump(ref, out, ensure_ascii=False)
    print(f"works written: {dict(kept)}; links of {len(links)} works, {len(ref['award'])} awards, "
          f"{len(ref['nomination'])} nominations, results held for {len(ref['held'])} works")


def load(path):
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def filled(path):
    return os.path.exists(path) and os.path.getsize(path) > 0


def key(f):
    return f"{f['fam']}-{f['qid']}"


def link_key(target):
    """A link target as the Markdown writes it and as the link table stores it: underscores or
    spaces, first letter case, percent-encoding and a #fragment do not matter."""
    t = unquote(target.split("#", 1)[0]).replace("_", " ").strip()
    return t[:1].upper() + t[1:]


def name_key(s):
    s = unicodedata.normalize("NFKD", s.lower())
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def checked(film, answer):
    """Rows whose quote is in the text, one per (award, category, result, recipients)."""
    text = pp.norm(pp.film_text(film))
    rows, seen, dropped = [], set(), 0
    for r in answer.get("results", []):
        k = (name_key(r["award"]), name_key(r["category"]), r["result"], tuple(sorted(name_key(x) for x in r["recipients"])))
        if not r["award"].strip() or not r["quote"] or pp.norm(r["quote"]) not in text:
            dropped += 1
        elif k not in seen:
            seen.add(k)
            rows.append(r)
    return rows, dropped


STOP = set("award awards prize prizes prix premio premios festival film films cinema movie movies international national the of for "
           "and de du des la le les l d et a au aux ceremony ceremonie annual society association critics circle academy".split())
LEAD = re.compile(r"^(?:(?:the|prix|award|awards|prize|trophee|grand prix)\s+)?(?:(?:for|de la|de l|du|des|de|d)\s+)?")


def category_key(s):
    """A category as the page writes it, without what only introduces it ("Prix du", "Award for")
    and without what follows a dash or a parenthesis ("Best Actor - Motion Picture Drama" keeps all,
    "Prix du Public (Audience Award)" keeps the first name)."""
    s = re.sub(r"\([^)]*\)", " ", s)
    k = name_key(s)
    return LEAD.sub("", k, count=1).strip()


def award_index(ref):
    """Lookups built once over the awards and nominations held: by exact name, by parent, by
    every ending of a name (whole words: a scan of the 18,000 awards per row took over half an hour
    on the full run), and the name keys of each item (English and French)."""
    if "_index" in ref:
        return ref["_index"]
    idx = {}
    for table in ("award", "nomination"):
        exact, children, endings, keys = defaultdict(set), defaultdict(set), defaultdict(set), {}
        by_id = {a["id"]: q for q, a in ref[table].items()}
        for q, a in ref[table].items():
            ks = {name_key(n) for n in (a["name"], a["name_fr"]) if n and name_key(n)}
            keys[q] = ks
            for k in ks:
                exact[k].add(q)
                words = k.split()
                for i in range(len(words)):
                    endings[" ".join(words[i:])].add(q)
            if a.get("parent") in by_id:
                children[by_id[a["parent"]]].add(q)
        idx[table] = {"exact": exact, "children": children, "endings": endings, "keys": keys}
    ref["_index"] = idx
    return idx


def tokens(s):
    return {t for t in name_key(s).split() if t not in STOP and not t.isdigit() and len(t) > 1}


# Words that tell nothing of the body that gives a prize: sharing one of them proves nothing.
GENERIC = {"award", "awards", "prize", "prizes", "prix", "grand", "best", "film", "films", "festival", "director", "jury", "medal",
           "honorary", "honor", "honour", "doctorate", "lyric", "lyrics", "audience", "ceremony", "star", "international"}
# A festival does not give the prizes of the critics or the academy of its city.
OTHER_BODY = {"critics", "academy", "association", "society", "state", "sports", "anime", "writers"}
SISTER = {"latin", "international"}


def other_body(row, keys):
    """True when a name that fits belongs to another body: "Chicago International Film Festival" +
    "Best Actor" is not the Chicago Film Critics Association's prize, nor "Grammy Awards" the Latin Grammys."""
    # All the words, not tokens(): STOP drops "international" and "critics", which decide here.
    said = {"international" if t.startswith("internationa") else t for t in name_key(row["award"] + " " + row["category"]).split()}
    words = {t for k in keys for t in k.split()}
    return bool(SISTER & words - said) or ("festival" in name_key(row["award"]).split() and "festival" not in words and bool(OTHER_BODY & words - said))


def by_name(row, family, ref, table):
    """The item of a row whose category is not linked, from the names: (qid, route) or (None, why).
    Never guessed: one candidate only, else nothing.
      exact    the category alone is the full name of an award ("AACTA Award for Best Film")
      family   the award link is a family we hold; one of its children ends with the category
               ("César Awards" + "Best Animated Film" -> "César Award for Best Animated Film")
      body     no family: one award ends with the category and carries every distinctive word of
               the award body ("Golden Globe Awards" + "Best Director" -> "Golden Globe Award for Best Director")"""
    idx = award_index(ref)[table]
    cat = category_key(row["category"])
    full = name_key(row["category"])
    if not cat:
        return None, "no category"
    body = tokens(row["award"])
    if len(idx["exact"].get(full, ())) == 1:
        # Wikidata holds items named just "Best Director" or "Best film": a name alone is an
        # answer only when it carries a word of the award body ("AACTA Award for Best Film").
        q = next(iter(idx["exact"][full]))
        if (body - GENERIC) & {t for k in idx["keys"][q] for t in k.split()}:
            return q, "name exact"

    ending = idx["endings"].get(cat, set())
    if family and idx["children"].get(family):
        hits = list(idx["children"][family] & ending)
        if len(hits) == 1:
            return hits[0], "name in family"
        return None, "family, %s" % ("no child with this name" if not hits else "several children")
    if not body or len(cat.split()) < 2:
        return None, "no family"
    hits = [q for q in ending if any(body <= set(k.split()) for k in idx["keys"][q])]
    if len(hits) == 1 and other_body(row, idx["keys"][hits[0]]):
        return None, "no family, name of another body"
    if len(hits) == 1:
        return hits[0], "name with body"
    return None, "no family, %s" % ("no award with this name" if not hits else "several awards")


def matched(row, links, ref, use_category_link=True):
    """The award item of a row: (qid, route) or (None, reason). The link of the category wins:
    its Wikipedia page has a Wikidata item, and T_WC_T2S_AWARD.ID_WIKIDATA is that item. Without
    it, the award link is the answer only when the row names no category (a prize that is its own
    category: "Palme d'Or", "Golden Frog"); else the names decide (by_name). A win is looked up
    in the awards, a nomination in the nominations."""
    table = "award" if row["result"] == "won" else "nomination"
    family = None
    if row["award_link"]:
        family = links.get(link_key(row["award_link"]))
    if use_category_link and row["category_link"]:
        qid = links.get(link_key(row["category_link"]))
        if qid and qid in ref[table]:
            return qid, "category link"
        if qid and (qid in ref["award"] or qid in ref["nomination"]):
            return None, "category link, held in the other table only"
        if qid:
            return None, "category link resolved, not held"
    if not row["category"].strip():
        if family and family in ref[table]:
            return family, "award link"
        return None, "no category, award not held"
    qid, how = by_name(row, family if family in ref["award"] else None, ref, table)
    if not qid and table == "nomination":
        # A category nobody was recorded as nominated for on Wikidata has no nomination row; the
        # awards table may still hold it. Reported apart: there is no nomination record to link to.
        q2, _ = by_name(row, family if family in ref["award"] else None, ref, "award")
        if q2:
            return None, "name found among awards only"
    return qid, how


def label_of(ref, qid):
    a = ref["award"].get(qid) or ref["nomination"].get(qid)
    return a["name"] if a else ""


def request(f, model=HAIKU):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    return Request(custom_id=key(f), params=MessageCreateParamsNonStreaming(
        model=model["id"], max_tokens=20000,
        system=[{"type": "text", "text": system_of(f["fam"]), "cache_control": {"type": "ephemeral"}}],
        output_config={"effort": model["effort"], "format": {"type": "json_schema", "schema": SCHEMA}},
        messages=[{"role": "user", "content": pp.film_text(f)}]))


def batch(c, requests, name):
    """Create the batch, or take up the one a previous run created and did not wait for (its id is
    kept in batch-<name>.txt, so a run interrupted while the batch processes does not pay twice)."""
    import reception_labels as rl
    id_path = os.path.join(WORKDIR, f"batch-{name}.txt")
    if os.path.exists(id_path):
        with open(id_path, encoding="utf-8") as fh:
            batch_id = fh.read().strip()
        print(f"{name}: batch {batch_id} taken up", flush=True)
    else:
        batch_id = c.messages.batches.create(requests=requests).id
        with open(id_path, "w", encoding="utf-8") as fh:
            fh.write(batch_id)
        print(f"{name}: batch {batch_id}, {len(requests)} requests", flush=True)
    rows = list(rl.batch_results(c, batch_id))
    with open(os.path.join(WORKDIR, f"answers-{name}.jsonl"), "w", encoding="utf-8") as out:
        for rec in rows:
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")


def row_text(i, r):
    return (f"{i}. {r['result']} ({r['result_text']}) | award: {r['award']} | category: {r['category'] or '-'} | "
            f"year: {r['year'] or '-'} | recipients: {', '.join(r['recipients']) or '-'} | quote: \"{r['quote']}\"")


def run(envfile):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    films = load(FILMS)
    c = pp.client(envfile)
    if not filled(os.path.join(WORKDIR, "answers-haiku.jsonl")):
        batch(c, [request(f) for f in films], "haiku")
    answers = {r["qid"]: r for r in load(os.path.join(WORKDIR, "answers-haiku.jsonl")) if "answer" in r}
    requests = []
    for fam, n in JUDGED.items():
        pool = [f for f in films if f["fam"] == fam and key(f) in answers]
        pool.sort(key=lambda f: zlib.crc32(f["qid"].encode()))
        for f in pool[:n]:
            rows, _ = checked(f, answers[key(f)]["answer"])
            listing = "\n".join(row_text(i + 1, r) for i, r in enumerate(rows)) or "(no row)"
            requests.append(Request(custom_id=key(f), params=MessageCreateParamsNonStreaming(
                model=JUDGE["id"], max_tokens=JUDGE["max_tokens"],
                system=[{"type": "text", "text": JUDGE_SYSTEM + system_of(fam), "cache_control": {"type": "ephemeral"}}],
                output_config={"effort": JUDGE["effort"], "format": {"type": "json_schema", "schema": JUDGE_SCHEMA}},
                messages=[{"role": "user", "content": f"# Text\n\n{pp.film_text(f)}\n\n# Rows\n\n{listing}"}])))
    if requests and not filled(os.path.join(WORKDIR, "answers-judge.jsonl")):
        batch(c, requests, "judge")


def report():
    films = {key(f): f for f in load(FILMS)}
    answers = {r["qid"]: r for r in load(os.path.join(WORKDIR, "answers-haiku.jsonl"))}
    judge_path = os.path.join(WORKDIR, "answers-judge.jsonl")
    judge = {r["qid"]: r for r in load(judge_path)} if os.path.exists(judge_path) else {}
    with open(REFERENCE, encoding="utf-8") as fh:
        ref = json.load(fh)
    lines = []
    say = lines.append
    tin = sum(r.get("input_tokens", 0) for r in answers.values())
    tout = sum(r.get("output_tokens", 0) for r in answers.values())
    cost = (tin * HAIKU["price"][0] + tout * HAIKU["price"][1]) / 1e6 / 2
    stops = Counter(r.get("stop_reason") or r.get("status") for r in answers.values() if "answer" not in r)
    say(f"Haiku: {tin:,} tokens in, {tout:,} out, ${cost:.3f} for {len(answers)} works, "
        f"${cost / max(1, len(answers)) * 1000:.2f} per 1,000; without an answer: {dict(stops)}\n")
    for fam, name in (("M", "English movies"), ("F", "French movies"), ("S", "English series"), ("T", "French series")):
        keys = [k for k in films if films[k]["fam"] == fam]
        if not keys:
            continue
        result, route, dropped, with_rows = Counter(), Counter(), 0, 0
        name_check, name_bad = Counter(), []
        new, known, examples = Counter(), Counter(), []
        held_found = held_total = 0
        for k in keys:
            if "answer" not in answers.get(k, {}):
                continue
            rows, d = checked(films[k], answers[k]["answer"])
            dropped += d
            with_rows += bool(rows)
            held = ref["held"].get(films[k]["qid"], [])
            held_won = {h["award"] for h in held if h["kind"] in ("MA", "SA", "PA")}
            held_nom = {h["award"] for h in held if h["kind"] in ("MN", "SN")}
            found = set()
            for r in rows:
                result[r["result"]] += 1
                if r["result"] == "other":
                    continue
                qid, how = matched(r, ref["links"].get(k, {}), ref)
                route[(r["result"], how)] += 1
                if r["category_link"]:
                    # Rows whose category is linked give the truth for free: what would the names
                    # alone have answered?
                    truth = ref["links"].get(k, {}).get(link_key(r["category_link"]))
                    guess, _ = matched(r, ref["links"].get(k, {}), ref, use_category_link=False)
                    if truth and guess:
                        name_check["same" if guess == truth else "different"] += 1
                        if guess != truth and len(name_bad) < 40:
                            name_bad.append(f"  - {k} names say {label_of(ref, guess)}, link says {label_of(ref, truth) or truth}: "
                                            f"{r['award']} / {r['category']}")
                if not qid:
                    continue
                found.add(qid)
                have = held_won if r["result"] == "won" else held_nom | held_won
                (known if qid in have else new)[r["result"]] += 1
                if qid not in have and len(examples) < 400:
                    examples.append(f"  - {k} new {r['result']} by {how}: {label_of(ref, qid)} ({r['year'] or '-'}) <- {r['award']} / {r['category'] or '-'}")
            held_total += len(held_won)
            held_found += len(held_won & found)
        n = sum(result.values())
        say(f"## {name}\n")
        say(f"- {len(keys)} works, {with_rows} with a result; {n} rows: {dict(result.most_common())}; {dropped} dropped by the quote check")
        for res in ("won", "nominated"):
            total = result[res]
            parts = ", ".join(f"{how} {c}" for (r_, how), c in sorted(route.items(), key=lambda x: -x[1]) if r_ == res)
            say(f"- {res}: {total} rows; matching: {parts}")
            say(f"  - matched to an award we hold: {known[res] + new[res]} ({(known[res] + new[res]) / max(1, total):.0%}); "
                f"already held for this work {known[res]}, NEW {new[res]}")
        say(f"- Names against links, on the rows whose category is linked: {dict(name_check)}")
        lines.extend(name_bad)
        say(f"- Wins Wikidata gives for these works: {held_total}; found again on the page and matched: {held_found} "
            f"({held_found / max(1, held_total):.0%})")
        ok = detail = wrong = missed = graded = 0
        bad = []
        for k in keys:
            r = judge.get(k)
            if not r or "answer" not in r:
                continue
            graded += 1
            rows, _ = checked(films[k], answers[k]["answer"])
            for g in r["answer"]["grades"]:
                if g["verdict"] == "correct":
                    ok += 1
                    continue
                if g["verdict"] == "wrong_detail":
                    detail += 1
                else:
                    wrong += 1
                if 0 < g["id"] <= len(rows):
                    bad.append(f"  - {k} {g['verdict']}: {row_text(g['id'], rows[g['id'] - 1])[:260]} ({g['reason']})")
            for m in r["answer"]["missed"]:
                missed += 1
                bad.append(f"  - {k} missed: {m['what']} (\"{m['quote'][:140]}\")")
        if graded:
            good = ok + detail
            say(f"- Judge on {graded} works: {ok} correct, {detail} right result wrong detail, {wrong} wrong; precision on the "
                f"result {good / max(1, good + wrong):.0%} (strict {ok / max(1, good + wrong):.0%}); {missed} missed, "
                f"recall {good / max(1, good + missed):.0%}")
        lines.extend(bad)
        lines.extend(examples[:60])
        say("")
    jin = sum(r.get("input_tokens", 0) for r in judge.values())
    jout = sum(r.get("output_tokens", 0) for r in judge.values())
    say(f"Opus judge cost: ${(jin * JUDGE['price'][0] + jout * JUDGE['price'][1]) / 1e6 / 2:.2f}")
    out = os.path.join(WORKDIR, "report.md")
    with open(out, "w", encoding="utf-8") as fh:
        fh.write("# Awards stated in awards sections, pilot\n\n" + "\n".join(lines) + "\n")
    print("\n".join(l for l in lines if not l.startswith("  - ") or "matched to" in l))
    print(f"report written to {out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["parse", "run", "report"])
    ap.add_argument("arg", nargs="?")
    ap.add_argument("--env", default=os.path.join("..", "tmdb-movie-preprocess", ".env"))
    args = ap.parse_args()
    if args.command == "parse":
        parse(args.arg)
    elif args.command == "run":
        run(args.env)
    else:
        report()
