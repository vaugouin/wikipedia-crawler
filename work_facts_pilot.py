"""Pilot of two more extractions from the English movie pages, with Claude Haiku 5.5 and an Opus 5.5 judge:
influence and homage between works (WIKIPEDIA-CRAWLER-034), versions and cuts (WIKIPEDIA-CRAWLER-035).

Same method as the production facts (production_facts_pilot.py, production_facts_judge.py): Haiku 5.5
with thinking reads about 200 films per family; every row carries the clause that states it and is
kept only when the clause is in the text; Opus 5.5 grades the rows of 40 films per family and lists
what Haiku missed. For influence, the report also counts how many named works a link of the page
resolves to a movie or series we hold.

    uv run --no-project python work_facts_pilot.py parse dumpdata/work-pilot/sample-work-facts-pilot-YYYYMMDD.txt
    uv run --no-project --with anthropic python work_facts_pilot.py run       # Haiku, then the Opus judge
    uv run --no-project python work_facts_pilot.py report

Work files go to dumpdata/work-pilot/ (git-ignored).
"""

import argparse
import base64
import json
import os
import re
import zlib
from collections import Counter, defaultdict

import production_facts_pilot as pp

WORKDIR = os.path.join("dumpdata", "work-pilot")
FILMS = os.path.join(WORKDIR, "films.jsonl")
LINKS = os.path.join(WORKDIR, "links.jsonl")
HAIKU = pp.MODELS["haiku-v2"]
JUDGE = {"id": "claude-opus-5-5", "effort": "high", "max_tokens": 16000, "price": (4.00, 20.00)}
JUDGED = 40

RELATIONS = ["influenced_by", "influenced", "homage_to", "parody_of", "references"]
VERSION_TYPES = ["theatrical", "directors_cut", "extended", "unrated", "censored", "restored",
                 "alternate_ending", "television", "colorized", "re_edited"]

COMMON = """General rules
- Explicit only. Every row needs a clause in the text that states it as a fact about this film. Never infer from what is merely plausible or from what you know about the film outside the text.
- For every row, give in "quote" the exact clause from the text, copied word for word, without ellipsis and without correction. One clause is enough.
- Most films give an empty list or a few rows. An empty list is a normal answer."""

SYSTEMS = {
    "I": f"""You read the legacy and influence sections of a film's English Wikipedia article (with its lead). Return the relations the text states between this film and another film or television series.

{COMMON}

Relations ("relations"), one row per other work and relation:
- work: the title of the other film or series as written in the text; year: its year when the text gives it, else null; kind: "film" or "series".
- relation, one of:
  - influenced_by: the text says this film was influenced or inspired by the other work (the makers cite it as an influence or a model).
  - influenced: the text says the other work was influenced or inspired by this film, or cites it as a model.
  - homage_to: the text says this film pays homage or tribute to the other work, or recreates a scene of it as a nod.
  - parody_of: the text says this film parodies or spoofs the other work.
  - references: the text says this film references, quotes or alludes to the other work (a line, a shot, a poster), short of homage.
- Only films and television series. A novel, a play, a painting, a song, a video game or a real event gives no row. A sequel, a prequel, a remake or the source work of this film gives no row (other tables hold them). A work that parodies or references this film is "influenced" only when the text says it was inspired by it; a later parody of this film is not a row of this film.""",
    "V": f"""You read the release, home media, restoration and censorship sections of a film's English Wikipedia article (with its lead). Return the versions of the film the text says exist.

{COMMON}

Versions ("versions"), one row per version:
- type, one of: theatrical (the cinema cut, only when the text contrasts it with another version), directors_cut, extended, unrated, censored (a cut version released somewhere because of censors or a rating board), restored (a restoration, 4K or otherwise), alternate_ending (a version with another ending), television (a version edited for broadcast), colorized, re_edited (any other re-edit: a special edition with changed scenes, a re-release cut).
- runtime_minutes: the length of that version in minutes when the text gives it, else null (convert "2 hours 15 minutes" to 135).
- year: the year of that version's release when the text gives it, else null.
- detail: a few words (where, by whom, what changed), or an empty string.
- A plain DVD or Blu-ray release of the same film is not a version. Only versions that differ in content or picture.
- Read the lead too: when it gives two running times ("114 minutes, 120 minutes (extended edition)"), give one row per version with its runtime (here theatrical and extended).
- A version made for another country with a different length or edit ("Japanese version, 102 minutes; English version, 89 minutes", an international cut) is re_edited, with the country in detail and its runtime.
- A segment of the film released on its own in cinemas is re_edited, with the segment in detail.
- A new restoration or remaster (4K, HDR master) is restored, whether the text says it was released or announced, with the year.""",
}

SCHEMAS = {
    "I": {"type": "object", "properties": {"relations": {"type": "array", "items": {
        "type": "object",
        "properties": {"work": {"type": "string"}, "year": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
                       "kind": {"type": "string", "enum": ["film", "series"]},
                       "relation": {"type": "string", "enum": RELATIONS}, "quote": {"type": "string"}},
        "required": ["work", "year", "kind", "relation", "quote"], "additionalProperties": False}}},
        "required": ["relations"], "additionalProperties": False},
    "V": {"type": "object", "properties": {"versions": {"type": "array", "items": {
        "type": "object",
        "properties": {"type": {"type": "string", "enum": VERSION_TYPES},
                       "runtime_minutes": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
                       "year": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
                       "detail": {"type": "string"}, "quote": {"type": "string"}},
        "required": ["type", "runtime_minutes", "year", "detail", "quote"], "additionalProperties": False}}},
        "required": ["versions"], "additionalProperties": False},
}
LIST_KEY = {"I": "relations", "V": "versions"}

# French pass (work_facts_run.py --lang fr): the same rules on the French article. Quotes stay in
# French word for word, because the quote check looks them up in the text; the other work keeps
# its title as the French text writes it, because the load resolves it by the anchor of a link of
# the same French page; "detail" is written in English like the English rows.
COMMON_FR = COMMON.replace(
    'give in "quote" the exact clause from the text, copied word for word, without ellipsis and without correction.',
    'give in "quote" the exact clause from the text, copied word for word in French, without translation, without ellipsis and without correction.'
) + """
- The text is in French. Write "work" as the French text writes the title, and "detail" in English."""
SYSTEMS_FR = {
    "I": SYSTEMS["I"].replace(COMMON, COMMON_FR).replace(
        "You read the legacy and influence sections of a film's English Wikipedia article",
        "You read the legacy, influence and \"Autour du film\" sections of a film's French Wikipedia article") + """

French wordings
- influenced_by: "s'inspire de", "inspiré par", "le réalisateur cite comme modèle", "influencé par".
- influenced: "a inspiré", "a influencé", "cité comme modèle par", "servira de modèle à".
- homage_to: "rend hommage à", "en hommage à", "clin d'œil appuyé à" when the text calls it an homage.
- parody_of: "parodie", "pastiche de".
- references: "fait référence à", "clin d'œil à", "allusion à", "on aperçoit l'affiche de", "reprend la réplique de".
- An "Autour du film" section mixes everything (shooting anecdotes, box office, trivia): only the relations above give rows.""",
    "V": SYSTEMS["V"].replace(COMMON, COMMON_FR).replace(
        "You read the release, home media, restoration and censorship sections of a film's English Wikipedia article",
        "You read the version, video release, restoration and censorship sections of a film's French Wikipedia article") + """

French wordings
- directors_cut: "director's cut", "version du réalisateur", "montage du réalisateur".
- extended: "version longue", "version intégrale" (when longer than the cinema cut).
- censored: "censuré", "coupé par la censure", "version expurgée", "interdit puis ressorti amputé de".
- restored: "version restaurée", "restauration 4K", "remasterisé".
- alternate_ending: "fin alternative", "autre fin".
- television: "version télévisée", "montage pour la télévision".
- colorized: "colorisé", "version colorisée".
- A French dub ("version française", "doublage") is not a version.""",
}
assert all("French Wikipedia article" in s and "word for word in French" in s for s in SYSTEMS_FR.values())

JUDGE_SYSTEM = """You check rows extracted from a film's English Wikipedia article. You receive the text, the rules the extractor followed, and a numbered list of rows with the clause each one quotes.

Grade every row against the text and the rules: correct (the text states it, under the rules) or wrong (the text does not state it, or the rules exclude it). Judge only from the text. Keep "reason" to a few words.
Then list in "missed" the rows the rules call for that the list does not have, each as a short description and the clause that states it, copied word for word.

The extractor's rules follow.

"""
JUDGE_SCHEMA = {
    "type": "object",
    "properties": {
        "grades": {"type": "array", "items": {"type": "object", "properties": {
            "id": {"type": "integer"}, "verdict": {"type": "string", "enum": ["correct", "wrong"]}, "reason": {"type": "string"}},
            "required": ["id", "verdict", "reason"], "additionalProperties": False}},
        "missed": {"type": "array", "items": {"type": "object", "properties": {
            "what": {"type": "string"}, "quote": {"type": "string"}},
            "required": ["what", "quote"], "additionalProperties": False}},
    },
    "required": ["grades", "missed"], "additionalProperties": False,
}


def parse(path):
    row = re.compile(r"^\| ([IV]) +\| (Q\d+) +\| +(\d+) \| +(\d+) \| ([A-Za-z0-9+/=]*) *\| ([A-Za-z0-9+/=]+) *\|$")
    link = re.compile(r"^\| L +\| (Q\d+) +\| (Q\d+) +\| ([A-Za-z0-9+/=]+) *\|$")
    sections, links = defaultdict(lambda: {"title": "", "pieces": {}}), defaultdict(set)
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.rstrip("\n")
            m = row.match(line)
            if m:
                fam, qid, order, n, title, piece = m.groups()
                sec = sections[(fam, qid, int(order))]
                sec["pieces"][int(n)] = piece
                if title:
                    sec["title"] = base64.b64decode(title).decode("utf-8", "replace")
                continue
            m = link.match(line)
            if m:
                links[m.group(1)].add((m.group(2), base64.b64decode(m.group(3)).decode("utf-8", "replace")))
    films = defaultdict(list)
    for (fam, qid, order), sec in sorted(sections.items()):
        raw = base64.b64decode("".join(p for _, p in sorted(sec["pieces"].items())))
        films[(fam, qid)].append({"order": order, "title": sec["title"], "text": pp.clean(raw.decode("utf-8", "replace"))})
    os.makedirs(WORKDIR, exist_ok=True)
    kept = Counter()
    with open(FILMS, "w", encoding="utf-8") as out:
        for (fam, qid), secs in sorted(films.items()):
            if any(s["order"] != 1 for s in secs):
                kept[fam] += 1
                out.write(json.dumps({"fam": fam, "qid": qid, "sections": secs}, ensure_ascii=False) + "\n")
    with open(LINKS, "w", encoding="utf-8") as out:
        for film, pairs in links.items():
            out.write(json.dumps({"qid": film, "links": sorted(pairs)}, ensure_ascii=False) + "\n")
    print(f"films written: {dict(kept)}; links for {len(links)} influence films")


def load(path):
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def key(f):
    return f"{f['fam']}-{f['qid']}"


def checked(film, answer):
    text = pp.norm(pp.film_text(film))
    rows, dropped = [], 0
    for r in answer.get(LIST_KEY[film["fam"]], []):
        if r["quote"] and pp.norm(r["quote"]) in text:
            rows.append(r)
        else:
            dropped += 1
    return rows, dropped


def batch(c, requests, name):
    import reception_labels as rl
    b = c.messages.batches.create(requests=requests)
    print(f"{name}: batch {b.id}, {len(requests)} requests", flush=True)
    with open(os.path.join(WORKDIR, f"answers-{name}.jsonl"), "w", encoding="utf-8") as out:
        for rec in rl.batch_results(c, b.id):
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")


def row_text(fam, i, r):
    if fam == "I":
        return f"{i}. {r['relation']} | work: {r['work']} ({r['year'] or '-'}, {r['kind']}) | quote: \"{r['quote']}\""
    return f"{i}. {r['type']} | runtime: {r['runtime_minutes'] or '-'} | year: {r['year'] or '-'} | {r['detail'] or '-'} | quote: \"{r['quote']}\""


def run(envfile):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    films = load(FILMS)
    c = pp.client(envfile)
    batch(c, [Request(custom_id=key(f), params=MessageCreateParamsNonStreaming(
        model=HAIKU["id"], max_tokens=HAIKU["max_tokens"], system=SYSTEMS[f["fam"]],
        output_config={"effort": HAIKU["effort"], "format": {"type": "json_schema", "schema": SCHEMAS[f["fam"]]}},
        messages=[{"role": "user", "content": pp.film_text(f)}])) for f in films], "haiku")
    answers = {r["qid"]: r for r in load(os.path.join(WORKDIR, "answers-haiku.jsonl")) if "answer" in r}
    requests = []
    for fam in ("I", "V"):
        pool = [f for f in films if f["fam"] == fam and key(f) in answers]
        pool.sort(key=lambda f: zlib.crc32(f["qid"].encode()))
        for f in pool[:JUDGED]:
            rows, _ = checked(f, answers[key(f)]["answer"])
            listing = "\n".join(row_text(fam, i + 1, r) for i, r in enumerate(rows)) or "(no row)"
            requests.append(Request(custom_id=key(f), params=MessageCreateParamsNonStreaming(
                model=JUDGE["id"], max_tokens=JUDGE["max_tokens"], system=JUDGE_SYSTEM + SYSTEMS[fam],
                output_config={"effort": JUDGE["effort"], "format": {"type": "json_schema", "schema": JUDGE_SCHEMA}},
                messages=[{"role": "user", "content": f"# Text\n\n{pp.film_text(f)}\n\n# Rows\n\n{listing}"}])))
    batch(c, requests, "judge")


def report():
    films = {key(f): f for f in load(FILMS)}
    links = {r["qid"]: r["links"] for r in load(LINKS)} if os.path.exists(LINKS) else {}
    answers = {r["qid"]: r for r in load(os.path.join(WORKDIR, "answers-haiku.jsonl"))}
    judge = {r["qid"]: r for r in load(os.path.join(WORKDIR, "answers-judge.jsonl"))}
    lines = []
    say = lines.append
    for fam, name in (("I", "Influence (WIKIPEDIA-CRAWLER-034)"), ("V", "Versions (WIKIPEDIA-CRAWLER-035)")):
        keys = [k for k in films if films[k]["fam"] == fam]
        tin = sum(answers[k].get("input_tokens", 0) for k in keys if k in answers)
        tout = sum(answers[k].get("output_tokens", 0) for k in keys if k in answers)
        cost = (tin * HAIKU["price"][0] + tout * HAIKU["price"][1]) / 1e6 / 2
        rows_by, dropped, with_rows = Counter(), 0, 0
        resolved = total = 0
        for k in keys:
            if "answer" not in answers.get(k, {}):
                continue
            rows, d = checked(films[k], answers[k]["answer"])
            dropped += d
            with_rows += bool(rows)
            for r in rows:
                rows_by[r["relation"] if fam == "I" else r["type"]] += 1
                if fam == "I":
                    total += 1
                    anchors = {pp.norm(a) for _, a in links.get(films[k]["qid"], [])}
                    resolved += pp.norm(r["work"]) in anchors
        say(f"## {name}\n")
        say(f"- {len(keys)} films, {with_rows} with a row; rows {dict(rows_by.most_common())}; {dropped} dropped by the quote check")
        say(f"- Haiku cost ${cost:.3f}, ${cost / max(1, len(keys)) * 1000:.2f} per 1,000 films")
        if fam == "I":
            say(f"- Named works matching a link of the page to a movie or series we hold: {resolved} of {total} ({resolved / max(1, total):.0%})")
        ok = wrong = missed = 0
        examples = []
        for k in keys:
            r = judge.get(k)
            if not r or "answer" not in r:
                continue
            rows, _ = checked(films[k], answers[k]["answer"])
            for g in r["answer"]["grades"]:
                if g["verdict"] == "correct":
                    ok += 1
                else:
                    wrong += 1
                    if 0 < g["id"] <= len(rows):
                        examples.append(f"  - {k} wrong: {row_text(fam, g['id'], rows[g['id'] - 1])[:200]} ({g['reason']})")
            for m in r["answer"]["missed"]:
                missed += 1
                examples.append(f"  - {k} missed: {m['what']} (\"{m['quote'][:120]}\")")
        say(f"- Judge: {ok} correct, {wrong} wrong (precision {ok / max(1, ok + wrong):.0%}), {missed} missed (recall {ok / max(1, ok + missed):.0%})")
        lines.extend(examples)
        say("")
    jin = sum(r.get("input_tokens", 0) for r in judge.values())
    jout = sum(r.get("output_tokens", 0) for r in judge.values())
    say(f"Opus judge cost: ${(jin * JUDGE['price'][0] + jout * JUDGE['price'][1]) / 1e6 / 2:.2f}")
    out = os.path.join(WORKDIR, "report.md")
    with open(out, "w", encoding="utf-8") as fh:
        fh.write("# Influence and versions pilot\n\n" + "\n".join(lines) + "\n")
    print(f"report written to {out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["parse", "run", "report"])
    ap.add_argument("arg", nargs="?")
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"))
    args = ap.parse_args()
    if args.command == "parse":
        parse(args.arg)
    elif args.command == "run":
        run(args.env)
    else:
        report()
