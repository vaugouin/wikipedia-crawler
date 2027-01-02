"""Three extractions from Wikipedia sections by Claude Haiku 5.5: the awards of persons, the filming
places of movies and series, the causes of death of persons.

Same recipe as the awards of movies and series (awards_run.py): the lead and the sections of one
family are sent with the links of the sections kept, strict JSON schema, Message Batches API, and
every row must quote the text, which a script checks. An Opus judge grades a sample first.

    uv run --no-project python section_facts_sql.py                      # the export queries
    uv run --no-project python section_facts_run.py parse                # dumpdata/facts-run/export-*.txt
    uv run --no-project --with anthropic python section_facts_run.py pilot TASK     # sample + judge, prints a report
    uv run --no-project --with anthropic python section_facts_run.py submit TASK
    uv run --no-project --with anthropic python section_facts_run.py fetch TASK     # waits, then retries the cut answers
    uv run --no-project python section_facts_run.py summary TASK
    uv run --no-project python section_facts_run.py sql TASK             # doc/sql/load-facts-TASK-N.sql (route 2)

TASK is awards, filming or death.

  awards   T_WC_T2S_WIKIPEDIA_AWARD, ITEM_TYPE 'person': the page's person is the one rewarded, and the
           work the prize was for is kept (WORK_NAME, WORK_LINK, WORK_ID_WIKIDATA).
  filming  T_WC_T2S_WIKIPEDIA_PLACE: the place by its link, else by the title of the article that bears
           its name in the links of all the pages read, else the larger place the text puts it in.
  death    T_WC_T2S_WIKIPEDIA_DEATH: the model picks the cause in the closed list of T_WC_T2S_DEATH.

Only staging tables are written. tmdb-movie-preprocess carries the matched rows into the T2S tables.
Work files go to dumpdata/facts-run/ (git-ignored).
"""

import argparse
import base64
import glob
import hashlib
import json
import os
import re
import time
import zlib
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor

import awards_pilot as ap
import production_facts_pilot as pp
from awards_run import q as awards_q

WORKDIR = os.path.join("dumpdata", "facts-run")
REFERENCE = os.path.join(WORKDIR, "reference.txt")
TASK_FAMILIES = {"awards": "PR", "filming": "ABGH", "death": "DE"}
FAMILY_LANG = {"P": "en", "R": "fr", "A": "en", "B": "fr", "G": "en", "H": "fr", "D": "en", "E": "fr"}
FAMILY_KIND = {"P": "person", "R": "person", "A": "movie", "B": "movie", "G": "serie", "H": "serie", "D": "person", "E": "person"}
PILOT_SIZE = {"P": 120, "R": 60, "A": 60, "B": 50, "G": 30, "H": 30, "D": 120, "E": 50}
JUDGED = {"P": 30, "R": 15, "A": 20, "B": 15, "G": 10, "H": 10, "D": 40, "E": 15}
PROMPT_VERSION = "2027-01-02"
PER_BATCH = 4000
MAX_TOKENS = {"awards": 32000, "filming": 12000, "death": 6000}
RETRY_MAX_TOKENS = 64000
PART_BYTES = 45_000_000

TEXT_ROW = re.compile(r"^\| ([PRABGHDE]) +\| (Q\d+) +\| +(\d+) \| +(\d+) \| ([A-Za-z0-9+/=]*) *\| ([A-Za-z0-9+/=]+) *\|$")
LINK_ROW = re.compile(r"^\| L([PRABGHDE]) +\| (Q\d+) +\| *([A-Za-z0-9+/=]*) *\| *([A-Za-z0-9+/=]*) *\| *(Q\d+) *\|$")

INTRO = """The sections are given as Markdown. A link is written [text](Target): the target is the title of the Wikipedia page it points to. Tables are given line by line, cells separated by "|"."""
QUOTE_RULE = """- For every row, give in "quote" the table line, the list item or the clause that states it, copied character for character with its links, without ellipsis and without correction. One line or one clause is enough.
- An empty list is a normal answer."""
FRENCH = """
- The text is in French. Copy the quotes and write the names as the French text writes them, without translation; the codes keep their English form."""

AWARDS_SYSTEM = f"""You read the awards and honours sections of a person's {{language}} Wikipedia article (with its lead). Return every award, honour and nomination the text states for this person.

{INTRO}

General rules
- Explicit only. Every row needs a table line, a list item or a clause in the text that states the result. Never add a result from what you know about the person outside the text.
- Only results of the person of the article, alone or shared with others (a duo, a cast, a band they belong to). A result the text gives to a relative, a colleague or another person gives no row. A prize of a film goes to the person only when the text lists it among the person's own awards.
{QUOTE_RULE}

Results ("results"), one row per award, category, year, work and result:
- award: the body, ceremony, festival or order that gives the prize, as the text writes it, without the link syntax ("Academy Awards", "Order of the British Empire").
- award_link: the target of the link on the award when the text links it, copied exactly; an empty string when it is not linked.
- category: the category or the name of the prize, as written ("Best Actress", "Commander"); an empty string when the text names none.
- category_link: the target of the link on the category when the text links it, copied exactly; an empty string otherwise.
- ceremony_link: the target of the link on the date, the year or the edition of the ceremony when the text links it ("49th_César_Awards"); an empty string otherwise.
- year: the year of the ceremony, of the festival edition or of the honour when the text gives it, else null.
- work: the title of the film, series, play, song or book the result was for, without the link syntax; an empty string when the text names none.
- work_link: the target of the link on the work when the text links it, copied exactly; an empty string otherwise.
- result, one of:
  - won: the prize was won, awarded or received, including an honour, a decoration, an honorary degree, a star on a walk of fame or an induction into a hall of fame.
  - nominated: the text says nominated, shortlisted for the final vote, or the result is pending.
  - other: any other outcome: runner-up, second or third place, finalist, special mention, selection.
- result_text: the outcome as the text writes it ("Won", "Nominated", "2nd place"); an empty string when it writes none.
- In a table, a cell shared by several lines (year, award, work) may be written on the first of them only, or be left empty below: carry it down to the lines it covers. A heading ("Nominations", "César Awards", "2012") gives its information to every line below it.
- A table line with several results gives one row per result. One prize for several works gives one row per work.
- A place on a magazine's list or a ranking, a retrospective, a jury membership, a record, a sales certification or the membership of an academy gives no row. A sports title, championship, league win or statistical lead (a wrestling championship, a batting title, an Olympic medal) gives no row; a prize voted to a sports person does (most valuable player, player of the year, a hall of fame). A summary line that only counts ("she won 12 awards") gives no row."""

FILMING_SYSTEM = f"""You read the filming sections of a film's or television series' {{language}} Wikipedia article (with its lead). Return the places where it was filmed.

{INTRO}

General rules
- Explicit only. Every row needs a clause in the text that says this work was filmed, shot or recorded in that place. Never add a place from what you know about the work outside the text.
- Real places only, where filming took place. These give no row: the place where the story is set, a place that was considered, planned or scouted and not used, the place a set recreates or a location stands in for, a place where only the post-production, the music, the casting or the release took place, a place where only sounds were recorded, a place where the crew lived or travelled without filming, and the filming places of another work.
{QUOTE_RULE}

Places ("places"), one row per place, the most precise the text names:
- place: the place as written, without the link syntax ("Hyde Park", "Vancouver", "Pinewood Studios"), without the larger place that follows it.
- place_link: the target of the link on the place when the text links it, copied exactly; an empty string when it is not linked.
- within: the town, else the region, else the country the text puts the place in, as written ("London" for "Hyde Park, London"); an empty string when the text gives none. A place that is only near, or outside, a town is not within it.
- within_link: the target of the link on that larger place, copied exactly; an empty string when it is not linked.
- kind, one of:
  - location: a town, region, country, landscape, street, building or site used for filming.
  - studio: a film or television studio, a sound stage, a backlot.
- A town or a region named as a filming place of its own, in addition to sites inside it, gives its own row. A street, a house or a shop without a name of its own gives no row: give the town instead.
- When several sentences name the same place, return it once."""

DEATH_SYSTEM = f"""You read the sections about the death, the illness or the last years of a person in their {{language}} Wikipedia article (with its lead). Return what the text says caused this person's own death.

{INTRO}

General rules
- Explicit only. Every row needs a clause in the text that states the cause or the manner of the death of the person of the article. Never add a cause from what you know outside the text, and never infer one: an illness the person had gives a row only when the text says they died of it, from its complications, or after it in words that present it as the cause ("died after a long battle with cancer").
- The death of a relative, a colleague or a character gives no row. A person who is alive, or whose death the text gives without a cause, gives an empty list.
- A cause the text presents as a rumour, a theory or a rejected hypothesis gives no row.
{QUOTE_RULE}

Causes ("causes"), one row per cause stated, two at most for the medical or physical cause (the illness, and its immediate consequence: "pneumonia brought on by leukemia" gives both) and one for the manner (suicide, homicide, accidental death, natural causes) when the text states it:
- cause: the cause as written, without the link syntax ("a heart attack", "complications of Parkinson's disease").
- cause_link: the target of the link on the cause when the text links it, copied exactly; an empty string when it is not linked.
- code: the entry of the closed list below that says the same thing, copied exactly. Choose the most precise entry that the text supports, never one more precise than the text. When only a broader entry covers the cause, give it if it is still specific (a rare cancer gives "cancer"). When no entry fits, or only "disease" or "illness" would, give an empty string. "natural causes" only when the text says natural causes or old age, "accidental death", "homicide" and "suicide" only when the text says so in words or describes the event without doubt (a car crash is an accident, a murder is a homicide).

Closed list: {{causes}}"""


def obj(**props):
    return {"type": "object", "properties": props, "required": list(props), "additionalProperties": False}


S = {"type": "string"}
SPEC = {
    "awards": {"list": "results", "system": AWARDS_SYSTEM, "item": obj(
        award=S, award_link=S, category=S, category_link=S, ceremony_link=S, year={"anyOf": [{"type": "integer"}, {"type": "null"}]},
        work=S, work_link=S, result={"type": "string", "enum": ["won", "nominated", "other"]}, result_text=S, quote=S)},
    "filming": {"list": "places", "system": FILMING_SYSTEM, "item": obj(
        place=S, place_link=S, within=S, within_link=S, kind={"type": "string", "enum": ["location", "studio"]}, quote=S)},
    "death": {"list": "causes", "system": DEATH_SYSTEM, "item": obj(cause=S, cause_link=S, code=S, quote=S)},
}

JUDGE_SYSTEM = """You check rows extracted from sections of a Wikipedia article. You receive the text, the rules the extractor followed, and a numbered list of rows with the clause each one quotes.

Grade every row against the text and the rules: correct, wrong_detail (the main fact is right and stated, but a secondary field is wrong or mixed with another line), or wrong (the text does not state it, or the rules exclude it). Judge only from the text. Keep "reason" to a few words.
Then list in "missed" the facts the rules call for that the list does not have, each with the clause that states it, copied word for word.

The extractor's rules follow.

"""


def family_path(fam, kind="pages"):
    return os.path.join(WORKDIR, f"{kind}-{fam}.jsonl")


def load_reference():
    """The closed lists of T2S: awards and nominations in the shape awards_pilot.matched() reads,
    places by item and by name, causes of death by name."""
    ref = {"award": {}, "nomination": {}, "place": {}, "death": {}, "above": defaultdict(set)}
    with open(REFERENCE, encoding="utf-8") as fh:
        for line in fh:
            m = re.match(r"^\| AN +\| (Q\d+) +\| (Q\d+) +\|", line)
            if m:
                ref["above"][m.group(1)].add(m.group(2))
            if not re.match(r"^\| (AW|NO|LO|DE) ", line):
                continue
            kind, ident, item, name, name_fr, extra = [c.strip() for c in line.strip().strip("|").split("|")]
            name, name_fr = ap.b64(name), ap.b64(name_fr)
            if kind in ("AW", "NO") and item.startswith("Q"):
                ref["award" if kind == "AW" else "nomination"][item] = {
                    "id": int(ident), "name": name, "name_fr": name_fr, "parent": int(extra) if extra.isdigit() else None}
            elif kind == "LO" and item.startswith("Q"):
                ref["place"][item] = {"id": int(ident), "name": name, "name_fr": name_fr, "type": extra}
            elif kind == "DE" and name:
                prop, count = extra.split()
                # The same name can exist as a cause (P509) and as a manner (P1196): most persons wins.
                if name not in ref["death"] or ref["death"][name]["count"] < int(count):
                    ref["death"][name] = {"item": item, "prop": prop, "count": int(count)}
    return ref


def parse_family(fam):
    """The export files of one family to pages-<fam>.jsonl and links-<fam>.jsonl, read line by line
    (the rows of a page follow each other)."""
    from section_facts_sql import EXPORTS
    from production_facts_run import strip_infobox_fr
    name, n_pages = EXPORTS[fam][0], 0
    page, sections, links = None, {}, defaultdict(dict)
    with open(family_path(fam), "w", encoding="utf-8") as out:
        def flush():
            nonlocal n_pages
            secs = []
            for order in sorted(sections):
                raw = base64.b64decode("".join(p for _, p in sorted(sections[order]["pieces"].items()))).decode("utf-8", "replace")
                text = pp.clean(raw) if order == 1 else ap.clean_awards(raw)
                if order == 1 and FAMILY_LANG[fam] == "fr":
                    text = strip_infobox_fr(text)
                secs.append({"order": order, "title": sections[order]["title"], "text": text})
            if any(s["order"] != 1 and s["text"] for s in secs):
                n_pages += 1
                out.write(json.dumps({"fam": fam, "qid": page, "sections": secs}, ensure_ascii=False) + "\n")

        for path in sorted(glob.glob(os.path.join(WORKDIR, f"export-{name}-*.txt"))):
            with open(path, encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    line = line.rstrip("\r\n")
                    m = TEXT_ROW.match(line)
                    if m:
                        _, qid, order, n, title, piece = m.groups()
                        if qid != page:
                            if page:
                                flush()
                            page, sections = qid, {}
                        sec = sections.setdefault(int(order), {"title": "", "pieces": {}})
                        sec["pieces"][int(n)] = piece
                        if title:
                            sec["title"] = ap.b64(title)
                        continue
                    m = LINK_ROW.match(line)
                    if m:
                        _, qid, target, final, item = m.groups()
                        for t in (ap.b64(target), ap.b64(final)):
                            if t:
                                links[qid][ap.link_key(t)] = item
        if page:
            flush()
    with open(family_path(fam, "links"), "w", encoding="utf-8") as out:
        for qid, found in links.items():
            out.write(json.dumps({"qid": qid, "links": found}, ensure_ascii=False) + "\n")
    print(f"{fam} {name}: {n_pages} pages, links of {len(links)}", flush=True)


def pages(task):
    return [f for fam in TASK_FAMILIES[task] for f in ap.load(family_path(fam))]


def page_links(task):
    return {f"{fam}-{r['qid']}": r["links"] for fam in TASK_FAMILIES[task] for r in ap.load(family_path(fam, "links"))}


def system_of(task, fam, ref):
    text = SPEC[task]["system"].replace("{language}", "French" if FAMILY_LANG[fam] == "fr" else "English")
    if task == "death":
        text = text.replace("{causes}", "; ".join(sorted(ref["death"], key=str.lower)) + ".")
    return text + (FRENCH if FAMILY_LANG[fam] == "fr" else "")


def request(task, f, ref, max_tokens=None):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    schema = obj(**{SPEC[task]["list"]: {"type": "array", "items": SPEC[task]["item"]}})
    return Request(custom_id=ap.key(f), params=MessageCreateParamsNonStreaming(
        model=ap.HAIKU["id"], max_tokens=max_tokens or MAX_TOKENS[task],
        system=[{"type": "text", "text": system_of(task, f["fam"], ref), "cache_control": {"type": "ephemeral"}}],
        output_config={"effort": ap.HAIKU["effort"], "format": {"type": "json_schema", "schema": schema}},
        messages=[{"role": "user", "content": pp.film_text(f)}]))


def save_batch(c, batch_id, path):
    """Wait for a batch, then write one line per answer, with the usage."""
    if os.path.exists(path):
        return
    while c.messages.batches.retrieve(batch_id).processing_status != "ended":
        time.sleep(30)
    n = Counter()
    with open(path + ".tmp", "w", encoding="utf-8") as out:
        for result in c.messages.batches.results(batch_id):
            n[result.result.type] += 1
            rec = {"qid": result.custom_id, "status": result.result.type}
            if result.result.type == "succeeded":
                msg = result.result.message
                u = msg.usage
                rec.update(stop_reason=msg.stop_reason, input_tokens=u.input_tokens, output_tokens=u.output_tokens,
                           cache_read=u.cache_read_input_tokens or 0, cache_write=u.cache_creation_input_tokens or 0)
                try:
                    rec["answer"] = json.loads(next((x.text for x in msg.content if x.type == "text"), ""))
                except ValueError:
                    pass
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")
    os.replace(path + ".tmp", path)
    print(f"{batch_id}: {dict(n)}", flush=True)


def once(c, name, requests):
    """A batch created once: its id is kept, so that an interrupted run does not pay twice."""
    id_path = os.path.join(WORKDIR, f"batch-{name}.txt")
    if not os.path.exists(id_path):
        batch_id = c.messages.batches.create(requests=requests).id
        with open(id_path, "w") as fh:
            fh.write(batch_id)
        print(f"{name}: {batch_id}, {len(requests)} requests", flush=True)
    path = os.path.join(WORKDIR, f"answers-{name}.jsonl")
    save_batch(c, open(id_path).read().strip(), path)
    return {r["qid"]: r for r in ap.load(path)}


def cost(records, model):
    pin, pout = model["price"]
    return sum(r.get("input_tokens", 0) * pin + r.get("cache_write", 0) * pin * 1.25 + r.get("cache_read", 0) * pin * 0.1
               + r.get("output_tokens", 0) * pout for r in records) / 1e6 / 2


# ---- what is kept of an answer, and what it is matched to -----------------------------------------

# T_WC_T2S_DEATH holds several entries for one cause: "heart attack" has 3 persons against 3,202 for
# "myocardial infarction". The model picks either, so each rare twin goes to the entry Wikidata fills,
# else a question on one cause finds only a part of the persons. An empty name drops a code that says
# nothing of the cause.
SAME_CAUSE = {
    "heart attack": "myocardial infarction", "airplane crash": "aviation accident", "aircraft crash": "aviation accident",
    "accident": "accidental death", "murder": "homicide", "assassination": "homicide",
    "postoperative complications": "surgical complications", "Bloodstream infection": "sepsis",
    "Lewy body dementia": "dementia with Lewy bodies", "AIDS related disease": "death from AIDS-related complications",
    "HIV/AIDS": "death from AIDS-related complications", "execution": "capital punishment",
    "complication": "", "disease": "", "illness": "", "terminal illness": "", "collapse": "", "undetermined": "",
    "pending investigation": "", "organ dysfunction": "",
}


def cause_code(r, known):
    """The entry of the closed list kept for a cause. "complications from a stroke" coded "complication"
    goes to the longest entry its words hold, unless surgery stands between the two."""
    code = SAME_CAUSE.get(r["code"], r["code"])
    if r["code"] == "complication" and "surgery" not in r["cause"].lower():
        names = [n for n in known if SAME_CAUSE.get(n, n) and re.search(rf"\b{re.escape(n.lower())}\b", r["cause"].lower())]
        if names:
            code = max(names, key=len)
            code = SAME_CAUSE.get(code, code)
    return code if code in known else ""

def checked(task, f, answer, ref):
    """Rows whose quote is in the text, without doubles. A cause outside the closed list loses its
    code; a place name must be in the text."""
    text = pp.norm(pp.film_text(f))
    rows, seen, dropped = [], set(), 0
    for r in answer.get(SPEC[task]["list"], []):
        if task == "awards":
            name, k = r["award"], (ap.name_key(r["award"]), ap.name_key(r["category"]), r["result"], r["year"], ap.name_key(r["work"]))
        elif task == "filming":
            name, k = r["place"], (ap.name_key(r["place"]), ap.name_key(r["within"]))
        else:
            r = dict(r, code=cause_code(r, ref["death"]))
            name, k = r["cause"], r["code"] or ap.name_key(r["cause"])
        if not name.strip() or not r["quote"].strip() or pp.norm(r["quote"]) not in text:
            dropped += 1
        elif task == "filming" and pp.norm(name) not in text:
            dropped += 1
        elif k not in seen:
            seen.add(k)
            rows.append(r)
    return rows, dropped


# French pages link a town to "Liste de films tournés à Paris": that page is not the place.
LIST_PAGE = re.compile(r"^(Liste d|List of )|au cinéma$|in film$")


def place_titles(links, ref):
    """{title of a Wikipedia article: item} over the links of every page read, for the places we
    hold: an unlinked "Vancouver" is the subject of the article named Vancouver. A title must lead to
    the same item in 19 links of 20: a few stray links must not cost "Paris", and a title that truly
    names two places stays out. One dictionary per language."""
    found = {"en": defaultdict(Counter), "fr": defaultdict(Counter)}
    for k, page in links.items():
        for title, item in page.items():
            found[FAMILY_LANG[k[0]]][title][item] += 1
    out = {"en": {}, "fr": {}}
    for lang, titles in found.items():
        for title, items in titles.items():
            item, n = items.most_common(1)[0]
            if item in ref["place"] and n >= 0.95 * sum(items.values()):
                out[lang][title] = item
    return out


def match_place(r, links, titles, ref, use_links=True):
    """(item, route). The place itself by its link, then by the article that bears its name; else the
    larger place, same two ways. A linked place we do not hold is never replaced by a homonym, only by
    the larger place. When the text gives a larger place, a bare name counts only if the place found
    lies in it (T_WC_T2S_LOCATION_ANCESTOR): "Paris" in "Paris, Texas" must not become the capital."""
    def item_of(name, target):
        """(item, route, known): known says that the link settled the question, held or not."""
        if target and use_links and not LIST_PAGE.search(ap.link_key(target)):
            item = links.get(ap.link_key(target))
            if item:
                return (item if item in ref["place"] else None), "link", True
        for side in titles:
            item = side.get(ap.link_key(name.strip())) if name.strip() else None
            if item:
                return item, "name", False
        return None, None, False
    around, how_around, _ = item_of(r["within"], r["within_link"])
    item, how, by_link = item_of(r["place"], r["place_link"])
    if item and (by_link or not r["within"].strip() or around in ref["above"].get(item, ())):
        return item, how
    if not by_link and r["within"].strip():
        full, _, _ = item_of(f"{r['place'].strip()}, {r['within'].strip()}", "")
        if full:
            return full, "name"
    return (around, "within " + how_around) if around else (None, None)


def row_text(task, i, r):
    return f"{i}. " + " | ".join(f"{k}: {v if v not in ('', None) else '-'}" for k, v in r.items())


def sample(task):
    """A fixed draw per family: the same pages whatever the order of the files."""
    out = []
    for fam in TASK_FAMILIES[task]:
        rows = sorted(ap.load(family_path(fam)), key=lambda f: zlib.crc32(("facts" + f["qid"]).encode()))
        out += rows[:PILOT_SIZE[fam]]
    return out


def pilot(task, envfile, version):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    ref, c, films = load_reference(), pp.client(envfile), sample(task)
    name = f"pilot-{task}-{version}"
    answers = once(c, name, [request(task, f, ref) for f in films])
    grade_schema = ap.JUDGE_SCHEMA
    todo = []
    for fam in TASK_FAMILIES[task]:
        pool = [f for f in films if f["fam"] == fam and "answer" in answers.get(ap.key(f), {})][:JUDGED[fam]]
        for f in pool:
            rows, _ = checked(task, f, answers[ap.key(f)]["answer"], ref)
            listing = "\n".join(row_text(task, i, r) for i, r in enumerate(rows, 1)) or "(no row)"
            todo.append(Request(custom_id=ap.key(f), params=MessageCreateParamsNonStreaming(
                model=ap.JUDGE["id"], max_tokens=ap.JUDGE["max_tokens"],
                system=[{"type": "text", "text": JUDGE_SYSTEM + system_of(task, fam, ref), "cache_control": {"type": "ephemeral"}}],
                output_config={"effort": ap.JUDGE["effort"], "format": {"type": "json_schema", "schema": grade_schema}},
                messages=[{"role": "user", "content": f"# Text\n\n{pp.film_text(f)}\n\n# Rows\n\n{listing}"}])))
    judge = once(c, name + "-judge", todo)
    report(task, films, answers, judge, ref, os.path.join(WORKDIR, name + ".md"))


def report(task, films, answers, judge, ref, path):
    links = page_links(task)
    titles = place_titles(links, ref) if task == "filming" else None
    lines = []
    for fam in TASK_FAMILIES[task]:
        group = [f for f in films if f["fam"] == fam]
        stat, grades, bad, missed, judged = Counter(), Counter(), [], [], 0
        for f in group:
            k = ap.key(f)
            a = answers.get(k, {})
            if "answer" not in a:
                stat["no answer " + str(a.get("stop_reason") or a.get("status"))] += 1
                continue
            rows, d = checked(task, f, a["answer"], ref)
            stat["rows"] += len(rows)
            stat["dropped by the quote check"] += d
            stat["pages with a row"] += bool(rows)
            for r in rows:
                item, how = match_row(task, r, links.get(k, {}), titles, ref, FAMILY_LANG[f["fam"]])
                stat["matched" if item else "unmatched"] += 1
                if item:
                    stat["route " + str(how)] += 1
            g = judge.get(k, {}).get("answer")
            if g:
                judged += 1
                for x in g["grades"]:
                    grades[x["verdict"]] += 1
                    if x["verdict"] != "correct" and 0 < x["id"] <= len(rows):
                        bad.append(f"  - {k} {x['verdict']}: {row_text(task, x['id'], rows[x['id'] - 1])[:420]} ({x['reason']})")
                for x in g["missed"]:
                    missed.append(f"  - {k} missed: {x['what']} (\"{x['quote'][:160]}\")")
        right, wrong = grades["correct"] + grades["wrong_detail"], grades["wrong"]
        c = cost([answers[ap.key(f)] for f in group if ap.key(f) in answers], ap.HAIKU)
        lines.append(f"## {fam}: {len(group)} pages, ${c:.3f} (${c / max(1, len(group)) * 1000:.2f} per 1,000)")
        lines.append(f"- {dict(stat)}")
        lines.append(f"- judged {judged}: {dict(grades)}, {len(missed)} missed; precision {right / max(1, right + wrong):.0%} "
                     f"(strict {grades['correct'] / max(1, right + wrong):.0%}), recall {right / max(1, right + len(missed)):.0%}")
        lines += bad + missed
    lines.append(f"Judge cost ${cost(judge.values(), ap.JUDGE):.2f}")
    with open(path, "w", encoding="utf-8") as out:
        out.write("\n".join(lines) + "\n")
    print("\n".join(l for l in lines if not l.startswith("  - ")))


def match_row(task, r, links, titles, ref, lang):
    if task == "awards":
        return ap.matched(r, links, ref) if r["result"] != "other" else (None, None)
    if task == "filming":
        # Names are looked up among the titles of the page's language first: "Vienne" is the capital of
        # Austria on a French page and a French department on an English one.
        return match_place(r, links, [titles[lang], titles["fr" if lang == "en" else "en"]], ref)
    return (ref["death"][r["code"]]["item"], "closed list") if r["code"] else (None, None)


# ---- full run -------------------------------------------------------------------------------------

def batches_path(task):
    return os.path.join(WORKDIR, f"batches-{task}.json")


def submit(task, envfile):
    """Batches of PER_BATCH pages, in the order of the files; taken up where it stopped."""
    ref, c, todo = load_reference(), pp.client(envfile), pages(task)
    done = json.load(open(batches_path(task))) if os.path.exists(batches_path(task)) else []
    for i in range(sum(b["count"] for b in done if not b.get("retry")), len(todo), PER_BATCH):
        chunk = todo[i:i + PER_BATCH]
        batch = c.messages.batches.create(requests=[request(task, f, ref) for f in chunk])
        done.append({"id": batch.id, "count": len(chunk)})
        with open(batches_path(task), "w") as fh:
            json.dump(done, fh, indent=1)
        print(f"{task} {batch.id}: pages {i} to {i + len(chunk) - 1} of {len(todo)}", flush=True)


def answers_of(task):
    """The last usable answer of each page: a retry batch comes after the batch it retries."""
    out = {}
    for b in json.load(open(batches_path(task))):
        path = os.path.join(WORKDIR, f"answers-{b['id']}.jsonl")
        if os.path.exists(path):
            for r in ap.load(path):
                if "answer" in r or r["qid"] not in out:
                    out[r["qid"]] = r
    return out


def fetch(task, envfile):
    c = pp.client(envfile)
    done = json.load(open(batches_path(task)))
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda b: save_batch(c, b["id"], os.path.join(WORKDIR, f"answers-{b['id']}.jsonl")), done))
    if any(b.get("retry") for b in done):
        return
    # Cut by max_tokens, expired or failed: once more, with a higher limit.
    got = answers_of(task)
    todo = [f for f in pages(task) if "answer" not in got.get(ap.key(f), {}) and got.get(ap.key(f), {}).get("stop_reason") != "refusal"]
    if todo:
        ref = load_reference()
        batch = c.messages.batches.create(requests=[request(task, f, ref, RETRY_MAX_TOKENS) for f in todo])
        done.append({"id": batch.id, "count": len(todo), "retry": True})
        with open(batches_path(task), "w") as fh:
            json.dump(done, fh, indent=1)
        print(f"{task} retry {batch.id}: {len(todo)} pages", flush=True)
        save_batch(c, batch.id, os.path.join(WORKDIR, f"answers-{batch.id}.jsonl"))


def summary(task):
    ref, got, links = load_reference(), answers_of(task), page_links(task)
    titles = place_titles(links, ref) if task == "filming" else None
    stat, rows_by, routes, dropped = Counter(), Counter(), Counter(), 0
    agree, names_bad = Counter(), []
    for f in pages(task):
        k = ap.key(f)
        a = got.get(k, {})
        stat[a.get("stop_reason") or a.get("status") or "not read"] += 1
        if "answer" not in a:
            continue
        rows, d = checked(task, f, a["answer"], ref)
        dropped += d
        rows_by[(f["fam"], "pages with a row")] += bool(rows)
        for r in rows:
            rows_by[(f["fam"], r.get("result", "row"))] += 1
            item, how = match_row(task, r, links.get(k, {}), titles, ref, FAMILY_LANG[f["fam"]])
            routes[how if item else "unmatched"] += 1
            if task == "filming" and r["place_link"]:
                # A linked place gives the truth for free: what would the name alone have answered?
                truth = links.get(k, {}).get(ap.link_key(r["place_link"]))
                guess, how2 = match_place(r, {}, [titles[FAMILY_LANG[f["fam"]]]], ref, use_links=False)
                if truth and guess and how2 == "name":
                    agree["same" if truth == guess else "different"] += 1
                    if truth != guess and len(names_bad) < 15:
                        names_bad.append(f"{r['place']} / {r['within']}: name {ref['place'][guess]['name']}, link {r['place_link']}")
    print(f"{task}: {dict(stat)}; batch cost ${cost(got.values(), ap.HAIKU):.2f}")
    print(f"rows {dict(sorted(rows_by.items()))}; dropped by the quote check {dropped}")
    print(f"matching {dict(routes.most_common())}")
    if agree:
        print(f"names against links: {dict(agree)}", *names_bad, sep="\n  ")


# ---- load files -----------------------------------------------------------------------------------

def sha1(*parts):
    return hashlib.sha1("|".join(str(p) for p in parts).encode("utf-8")).hexdigest()


def q(value):
    r"""As awards_run.q, with a slash for the backslash of the sequences the mariadb client takes for a command
    (\! \. \T \P \e), which a page can hold: the server gate refuses a file that contains one."""
    return awards_q(re.sub(r"\\+(?=[!.TPe])", "/", value) if isinstance(value, str) else value)


def cell(s, n=300):
    return (s or "").strip()[:n] or None


TABLE = {"awards": "T_WC_T2S_WIKIPEDIA_AWARD", "filming": "T_WC_T2S_WIKIPEDIA_PLACE", "death": "T_WC_T2S_WIKIPEDIA_DEATH"}
# Persons have a task name of their own: the load of movies and series replaces every hash of task
# 'awards', and process 89 of tmdb-movie-preprocess counts them to tell a half-loaded table.
READ_TASK = {"awards": "awards_person", "filming": "filming", "death": "death"}
COLUMNS = {
    "awards": "ID_WIKIDATA, ITEM_TYPE, LANG, ROW_KEY, AWARD_NAME, AWARD_LINK, CATEGORY_NAME, CATEGORY_LINK, CEREMONY_LINK, AWARD_YEAR, "
              "WORK_NAME, WORK_LINK, WORK_ID_WIKIDATA, RESULT_CODE, RESULT_TEXT, EVIDENCE, AWARD_ID_WIKIDATA, CEREMONY_ID_WIKIDATA, MATCH_ROUTE",
    "filming": "ID_WIKIDATA, ITEM_TYPE, LANG, ROW_KEY, PLACE_NAME, PLACE_LINK, WITHIN_NAME, WITHIN_LINK, PLACE_KIND, EVIDENCE, "
               "PLACE_ID_WIKIDATA, LOCATION_ID_WIKIDATA, MATCH_ROUTE",
    "death": "ID_WIKIDATA, ITEM_TYPE, LANG, ROW_KEY, CAUSE_NAME, CAUSE_LINK, CAUSE_LINK_ID_WIKIDATA, EVIDENCE, DEATH_ID_WIKIDATA, DEATH_SOURCE",
}


def values(task, f, r, links, titles, ref):
    lang, kind = FAMILY_LANG[f["fam"]], FAMILY_KIND[f["fam"]]
    item, route = match_row(task, r, links, titles, ref, lang)
    def linked(target):
        return links.get(ap.link_key(target)) if target else None
    if task == "awards":
        year = r["year"] if isinstance(r["year"], int) and 1800 <= r["year"] <= 2100 else None
        rk = sha1(ap.name_key(r["award"]), ap.name_key(r["category"]), r["result"], year, ap.name_key(r["work"]))
        return (f["qid"], kind, lang, rk, cell(r["award"]), cell(r["award_link"]), cell(r["category"]), cell(r["category_link"]),
                cell(r["ceremony_link"]), year, cell(r["work"]), cell(r["work_link"]), linked(r["work_link"]), r["result"],
                cell(r["result_text"], 100), r["quote"], item, linked(r["ceremony_link"]), route if item else None)
    if task == "filming":
        rk = sha1(ap.name_key(r["place"]), ap.name_key(r["within"]))
        return (f["qid"], kind, lang, rk, cell(r["place"]), cell(r["place_link"]), cell(r["within"]), cell(r["within_link"]), r["kind"],
                r["quote"], linked(r["place_link"]), item, route)
    rk = sha1(r["code"] or ap.name_key(r["cause"]))
    return (f["qid"], kind, lang, rk, cell(r["cause"]), cell(r["cause_link"]), linked(r["cause_link"]), r["quote"], item,
            ref["death"][r["code"]]["prop"] if r["code"] else None)


FINISH = {
    "awards": """UPDATE T_WC_T2S_WIKIPEDIA_AWARD w JOIN T_WC_T2S_PERSON p ON p.ID_WIKIDATA = w.ID_WIKIDATA
  SET w.ID_PERSON = p.ID_PERSON WHERE w.ITEM_TYPE = 'person';
-- The work the prize was for, by the link of the page.
UPDATE T_WC_T2S_WIKIPEDIA_AWARD w JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = w.WORK_ID_WIKIDATA
  SET w.ID_MOVIE = m.ID_MOVIE WHERE w.ITEM_TYPE = 'person';
UPDATE T_WC_T2S_WIKIPEDIA_AWARD w JOIN T_WC_T2S_SERIE s ON s.ID_WIKIDATA = w.WORK_ID_WIKIDATA
  SET w.ID_SERIE = s.ID_SERIE WHERE w.ITEM_TYPE = 'person';
UPDATE T_WC_T2S_WIKIPEDIA_AWARD w JOIN T_WC_T2S_AWARD a ON a.ID_WIKIDATA = w.AWARD_ID_WIKIDATA
  SET w.ID_AWARD = a.ID_AWARD WHERE w.ITEM_TYPE = 'person' AND w.RESULT_CODE = 'won' AND COALESCE(a.DELETED, 0) = 0;
UPDATE T_WC_T2S_WIKIPEDIA_AWARD w JOIN T_WC_T2S_NOMINATION n ON n.ID_WIKIDATA = w.AWARD_ID_WIKIDATA
  SET w.ID_NOMINATION = n.ID_NOMINATION WHERE w.ITEM_TYPE = 'person' AND w.RESULT_CODE = 'nominated' AND COALESCE(n.DELETED, 0) = 0;

SELECT LANG, RESULT_CODE, COUNT(*) AS RESULTS, COUNT(DISTINCT ID_WIKIDATA) AS PERSONS, SUM(ID_PERSON IS NOT NULL) AS WITH_PERSON,
       SUM(ID_AWARD IS NOT NULL OR ID_NOMINATION IS NOT NULL) AS WITH_T2S_AWARD, SUM(ID_MOVIE IS NOT NULL OR ID_SERIE IS NOT NULL) AS WITH_T2S_WORK
FROM T_WC_T2S_WIKIPEDIA_AWARD WHERE ITEM_TYPE = 'person' GROUP BY LANG, RESULT_CODE;
""",
    "filming": """SELECT ITEM_TYPE, LANG, COUNT(*) AS PLACES, COUNT(DISTINCT ID_WIKIDATA) AS WORKS, SUM(LOCATION_ID_WIKIDATA IS NOT NULL) AS MATCHED
FROM T_WC_T2S_WIKIPEDIA_PLACE GROUP BY ITEM_TYPE, LANG;
""",
    "death": """SELECT LANG, COUNT(*) AS CAUSES, COUNT(DISTINCT ID_WIKIDATA) AS PERSONS, SUM(DEATH_ID_WIKIDATA IS NOT NULL) AS MATCHED
FROM T_WC_T2S_WIKIPEDIA_DEATH GROUP BY LANG;
""",
}


def sql(task):
    """doc/sql/load-facts-<task>-N.sql: numbered parts below GitHub's 100 MB. The first empties the
    rows it replaces, the last writes the hashes, so a load stopped half-way leaves no hash."""
    ref, got, links = load_reference(), answers_of(task), page_links(task)
    titles = place_titles(links, ref) if task == "filming" else None
    table, rows, reads, n_match = TABLE[task], [], [], 0
    for f in pages(task):
        k = ap.key(f)
        if "answer" not in got.get(k, {}):
            continue
        kept, _ = checked(task, f, got[k]["answer"], ref)
        h = hashlib.sha256(pp.film_text(f).encode("utf-8")).hexdigest()
        reads.append(f"({q(READ_TASK[task])}, {q(f['qid'])}, {q(FAMILY_LANG[f['fam']])}, {q(h)}, {q(ap.HAIKU['id'])}, "
                     f"{q(PROMPT_VERSION)}, NOW(), {len(kept)}, 0, CURDATE(), NOW())")
        for order, r in enumerate(kept, 1):
            v = values(task, f, r, links.get(k, {}), titles, ref)
            n_match += bool(match_row(task, r, links.get(k, {}), titles, ref, FAMILY_LANG[f["fam"]])[0])
            rows.append("(" + ", ".join(q(x) for x in v) + f", {order}, 0, CURDATE(), NOW())")
    statements = [f"INSERT IGNORE INTO {table} ({COLUMNS[task]}, DISPLAY_ORDER, DELETED, DAT_CREAT, TIM_UPDATED) VALUES\n"
                  + ",\n".join(rows[i:i + 300]) + ";\n" for i in range(0, len(rows), 300)]
    statements += ["INSERT INTO T_WC_T2S_WIKIPEDIA_LLM_READ (TASK, ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_READ, ROW_COUNT, "
                   "DELETED, DAT_CREAT, TIM_UPDATED) VALUES\n" + ",\n".join(reads[i:i + 500])
                   + "\nON DUPLICATE KEY UPDATE TEXT_HASH = VALUES(TEXT_HASH), MODEL = VALUES(MODEL), PROMPT_VERSION = VALUES(PROMPT_VERSION), "
                     "TIM_READ = VALUES(TIM_READ), ROW_COUNT = VALUES(ROW_COUNT), TIM_UPDATED = NOW();\n" for i in range(0, len(reads), 500)]
    parts, size = [[]], 0
    for st in statements:
        n = len(st.encode("utf-8"))
        if size + n > PART_BYTES:
            parts.append([])
            size = 0
        parts[-1].append(st)
        size += n
    kinds = ", ".join(sorted({q(FAMILY_KIND[fam]) for fam in TASK_FAMILIES[task]}))
    for old in glob.glob(os.path.join("doc", "sql", f"load-facts-{task}-*.sql")):
        os.remove(old)
    for n, part in enumerate(parts, 1):
        with open(os.path.join("doc", "sql", f"load-facts-{task}-{n}.sql"), "w", encoding="utf-8", newline="\n") as out:
            out.write(f"-- {task}, part {n} of {len(parts)}: {len(rows)} rows read by {ap.HAIKU['id']} on {len(reads)} Wikipedia pages, "
                      f"{n_match} matched.\n-- Written by section_facts_run.py sql. Staging table {table} only. Needs "
                      f"migration-wikipedia-section-facts.sql.\n-- To be run by Philippe (route 2), the parts in order; to start again, run part 1 "
                      f"first.\n\nSET NAMES utf8mb4;\n\n")
            if n == 1:
                out.write(f"DELETE FROM {table} WHERE ITEM_TYPE IN ({kinds});\n\n")
            out.writelines(part)
            out.write("\n" + (FINISH[task] if n == len(parts) else f"SELECT {n} AS PART, COUNT(*) AS ROWS_SO_FAR FROM {table};\n"))
    print(f"load-facts-{task}-1 to -{len(parts)}.sql: {len(reads)} pages, {len(rows)} rows, {n_match} matched")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("command", choices=["parse", "pilot", "submit", "fetch", "summary", "sql"])
    parser.add_argument("task", choices=list(TASK_FAMILIES))
    parser.add_argument("--version", default="1", help="name of a pilot: a new one pays for a new batch")
    parser.add_argument("--env", default=os.path.join("..", "tmdb-movie-preprocess", ".env"))
    args = parser.parse_args()
    if args.command == "parse":
        for letter in TASK_FAMILIES[args.task]:
            parse_family(letter)
    elif args.command == "pilot":
        pilot(args.task, args.env, args.version)
    elif args.command in ("submit", "fetch"):
        {"submit": submit, "fetch": fetch}[args.command](args.task, args.env)
    else:
        {"summary": summary, "sql": sql}[args.command](args.task)
