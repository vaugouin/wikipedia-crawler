"""Songs named in the music sections of movie and series pages (WIKIPEDIA-CRAWLER-036 step 2): pilot.

Step 1 (the links of the music sections to a song item, tmdb-movie-preprocess migration-t2s-songs.sql)
only finds a song when the page links to its article. Most songs in a film are named without a link,
in prose ("the film features 'Stuck in the Middle with You' by Stealers Wheel") or in a track list.
Claude Haiku 5.5 reads the lead and the music sections and returns each song the text says is used
in the work, with its performer and the clause that says so; an Opus 5.5 judge grades a sample.

Families (first column of the export): M English movie pages, F French movie pages, S English series
pages, T French series pages.

    # sample through the gate (doc/sql/sample-songs-pilot.sql), then:
    uv run --no-project python songs_pilot.py parse dumpdata/songs-pilot/export.txt
    uv run --no-project --with anthropic python songs_pilot.py run
    uv run --no-project python songs_pilot.py report

Work files go to dumpdata/songs-pilot/ (git-ignored).
"""

import argparse
import base64
import json
import os
import re
import zlib
from collections import Counter, defaultdict

import production_facts_pilot as pp

WORKDIR = os.path.join("dumpdata", "songs-pilot")
FILMS = os.path.join(WORKDIR, "films.jsonl")
HAIKU = pp.MODELS["haiku-v2"]  # Haiku 5.5, adaptive thinking, effort high, as for the other facts
JUDGE = {"id": "claude-opus-5-5", "effort": "high", "max_tokens": 16000, "price": (4.00, 20.00)}
JUDGED = {"M": 50, "F": 15, "S": 15}
FAMILY_LANG = {"M": "en", "S": "en", "F": "fr", "T": "fr"}
FAMILY_KIND = {"M": "movie", "F": "movie", "S": "serie", "T": "serie"}

USAGES = ["featured", "theme", "original", "end_credits", "performed_on_screen", "soundtrack_album"]

SYSTEM = """You read the music sections of a film's or television series' English Wikipedia article (with its lead). Return the songs the text says are used in this work.

General rules
- Explicit only. Every row needs a clause in the text that states the song is in this work, on its soundtrack, or written for it. Never add a song from what you know about the work outside the text.
- For every row, give in "quote" the exact clause from the text, copied word for word, without ellipsis and without correction. In a track list or a table, the quote is the line or cell that names the song, as written. One clause is enough.
- Many works give an empty list. An empty list is a normal answer.

Songs ("songs"), one row per song:
- title: the song title as written in the text, without the quotation marks around it.
- performer: the singer or band the text gives for this song in this work, as written; an empty string when the text gives none. Not the composer of the score.
- year: the year of the song's original release when the text gives it, else null.
- usage, one of:
  - theme: the opening, main title or theme song of the work.
  - original: a song written for this work (and not its theme): "an original song", nominated for Best Original Song.
  - end_credits: the song plays over the end credits.
  - performed_on_screen: a character or a cast member sings or plays it in the work.
  - featured: any other song the text says is heard or used in the work.
  - soundtrack_album: a song listed on a soundtrack album of the work (a track list or a sentence about the album) that the text does not otherwise say is heard in it.
- What is a song: a piece with lyrics, or a known recording with a title (pop and rock songs, standards, hymns, anthems, opera arias, carols, nursery rhymes). Not the cues of the film score composed as background music ("Main Title", "The Chase", "Suite from..."): a track list where every track is by the score composer gives no row. Not an album, not a symphony or a piece of classical music without lyrics, not a music video.
- A song only compared to, or used in another work (a sequel, the stage musical, a trailer, a video game), gives no row. A song from a soundtrack album "inspired by" the work that the text says is not in it gives no row.
- One row per song: when the text names it twice (in prose and in the track list), keep the row with the most precise usage."""

SYSTEM_FR = SYSTEM.replace(
    "You read the music sections of a film's or television series' English Wikipedia article",
    "You read the music sections of a film's or television series' French Wikipedia article"
).replace(
    "copied word for word, without ellipsis and without correction.",
    "copied word for word in French, without translation, without ellipsis and without correction."
) + """
- The text is in French. Write the title and the performer as the French text writes them.

French wordings
- theme: "chanson du générique", "thème principal", "générique de début".
- end_credits: "générique de fin".
- original: "chanson originale", "écrite pour le film", "composée spécialement".
- performed_on_screen: "interprète dans le film", "chante", "on entend X chanter".
- featured: "on entend", "figure dans le film", "utilisée dans", "la bande-son comprend"."""

SCHEMA = {"type": "object", "properties": {"songs": {"type": "array", "items": {
    "type": "object",
    "properties": {"title": {"type": "string"}, "performer": {"type": "string"},
                   "year": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
                   "usage": {"type": "string", "enum": USAGES}, "quote": {"type": "string"}},
    "required": ["title", "performer", "year", "usage", "quote"], "additionalProperties": False}}},
    "required": ["songs"], "additionalProperties": False}

JUDGE_SYSTEM = """You check rows extracted from a film's or series' Wikipedia article. You receive the text, the rules the extractor followed, and a numbered list of rows with the clause each one quotes.

Grade every row against the text and the rules: correct (the text states it, under the rules, and the title and performer are right), wrong_usage (the song is right, the usage is not), or wrong (the text does not state it, or the rules exclude it: a score cue, an album, a song of another work). Judge only from the text. Keep "reason" to a few words.
Then list in "missed" the songs the rules call for that the list does not have, each with its title and the clause that names it, copied word for word.

The extractor's rules follow.

"""
JUDGE_SCHEMA = {
    "type": "object",
    "properties": {
        "grades": {"type": "array", "items": {"type": "object", "properties": {
            "id": {"type": "integer"}, "verdict": {"type": "string", "enum": ["correct", "wrong_usage", "wrong"]},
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


def parse(path, films_path=None):
    """Export rows `| family | Qid | order | piece | base64 title | base64 piece |` to films.jsonl."""
    films_path = films_path or FILMS
    row = re.compile(r"^\| ([MFST]) +\| (Q\d+) +\| +(\d+) \| +(\d+) \| ([A-Za-z0-9+/=]*) *\| ([A-Za-z0-9+/=]+) *\|$")
    sections = defaultdict(lambda: {"title": "", "pieces": {}})
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            m = row.match(line.rstrip("\n"))
            if m:
                fam, qid, order, n, title, piece = m.groups()
                sec = sections[(fam, qid, int(order))]
                sec["pieces"][int(n)] = piece
                if title:
                    sec["title"] = base64.b64decode(title).decode("utf-8", "replace")
    films = defaultdict(list)
    for (fam, qid, order), sec in sorted(sections.items()):
        raw = base64.b64decode("".join(p for _, p in sorted(sec["pieces"].items())))
        text = pp.clean(raw.decode("utf-8", "replace"))
        if order == 1 and FAMILY_LANG[fam] == "fr":
            # The French lead opens with the infobox as a table: cast and figures, no song.
            from production_facts_run import strip_infobox_fr
            text = strip_infobox_fr(text)
        films[(fam, qid)].append({"order": order, "title": sec["title"], "text": text})
    os.makedirs(os.path.dirname(films_path), exist_ok=True)
    kept = Counter()
    with open(films_path, "w", encoding="utf-8") as out:
        for (fam, qid), secs in sorted(films.items()):
            if any(s["order"] != 1 for s in secs):
                kept[fam] += 1
                out.write(json.dumps({"fam": fam, "qid": qid, "sections": secs}, ensure_ascii=False) + "\n")
    print(f"works written: {dict(kept)}")


def load(path):
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def key(f):
    return f"{f['fam']}-{f['qid']}"


def checked(film, answer):
    """Rows whose quote is in the text, one per song title."""
    text = pp.norm(pp.film_text(film))
    rows, seen, dropped = [], set(), 0
    for r in answer.get("songs", []):
        t = pp.norm(r["title"])
        if not t or not r["quote"] or pp.norm(r["quote"]) not in text:
            dropped += 1
        elif t not in seen:
            seen.add(t)
            rows.append(r)
    return rows, dropped


def request(f, model=HAIKU):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    return Request(custom_id=key(f), params=MessageCreateParamsNonStreaming(
        model=model["id"], max_tokens=model["max_tokens"],
        system=[{"type": "text", "text": system_of(f["fam"]), "cache_control": {"type": "ephemeral"}}],
        output_config={"effort": model["effort"], "format": {"type": "json_schema", "schema": SCHEMA}},
        messages=[{"role": "user", "content": pp.film_text(f)}]))


def batch(c, requests, name):
    import reception_labels as rl
    b = c.messages.batches.create(requests=requests)
    print(f"{name}: batch {b.id}, {len(requests)} requests", flush=True)
    with open(os.path.join(WORKDIR, f"answers-{name}.jsonl"), "w", encoding="utf-8") as out:
        for rec in rl.batch_results(c, b.id):
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")


def row_text(i, r):
    return f"{i}. {r['usage']} | \"{r['title']}\" | performer: {r['performer'] or '-'} | year: {r['year'] or '-'} | quote: \"{r['quote']}\""


def run(envfile):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    films = load(FILMS)
    c = pp.client(envfile)
    if not os.path.exists(os.path.join(WORKDIR, "answers-haiku.jsonl")):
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
    batch(c, requests, "judge")


def report():
    films = {key(f): f for f in load(FILMS)}
    answers = {r["qid"]: r for r in load(os.path.join(WORKDIR, "answers-haiku.jsonl"))}
    judge = {r["qid"]: r for r in load(os.path.join(WORKDIR, "answers-judge.jsonl"))}
    lines = []
    say = lines.append
    tin = sum(r.get("input_tokens", 0) for r in answers.values())
    tout = sum(r.get("output_tokens", 0) for r in answers.values())
    cache = sum(r.get("cache_read", 0) for r in answers.values())
    cost = (tin * HAIKU["price"][0] + cache * HAIKU["price"][0] * 0.1 + tout * HAIKU["price"][1]) / 1e6 / 2
    say(f"Haiku cost ${cost:.3f} for {len(answers)} works, ${cost / max(1, len(answers)) * 1000:.2f} per 1,000\n")
    for fam, name in (("M", "English movies"), ("F", "French movies"), ("S", "English series")):
        keys = [k for k in films if films[k]["fam"] == fam]
        usage, dropped, with_rows, performer = Counter(), 0, 0, 0
        for k in keys:
            if "answer" not in answers.get(k, {}):
                continue
            rows, d = checked(films[k], answers[k]["answer"])
            dropped += d
            with_rows += bool(rows)
            for r in rows:
                usage[r["usage"]] += 1
                performer += bool(r["performer"])
        n = sum(usage.values())
        say(f"## {name}\n")
        say(f"- {len(keys)} works, {with_rows} with a song; {n} songs, {performer} with a performer; "
            f"{dict(usage.most_common())}; {dropped} dropped by the quote check")
        ok = usage_wrong = wrong = missed = 0
        examples = []
        for k in keys:
            r = judge.get(k)
            if not r or "answer" not in r:
                continue
            rows, _ = checked(films[k], answers[k]["answer"])
            for g in r["answer"]["grades"]:
                if g["verdict"] == "correct":
                    ok += 1
                    continue
                if g["verdict"] == "wrong_usage":
                    usage_wrong += 1
                else:
                    wrong += 1
                if 0 < g["id"] <= len(rows):
                    examples.append(f"  - {k} {g['verdict']}: {row_text(g['id'], rows[g['id'] - 1])[:220]} ({g['reason']})")
            for m in r["answer"]["missed"]:
                missed += 1
                examples.append(f"  - {k} missed: {m['what']} (\"{m['quote'][:120]}\")")
        good = ok + usage_wrong
        say(f"- Judge: {ok} correct, {usage_wrong} right song wrong usage, {wrong} wrong; precision on the song "
            f"{good / max(1, good + wrong):.0%} (strict {ok / max(1, good + wrong):.0%}); {missed} missed, "
            f"recall {good / max(1, good + missed):.0%}")
        lines.extend(examples)
        say("")
    jin = sum(r.get("input_tokens", 0) for r in judge.values())
    jout = sum(r.get("output_tokens", 0) for r in judge.values())
    say(f"Opus judge cost: ${(jin * JUDGE['price'][0] + jout * JUDGE['price'][1]) / 1e6 / 2:.2f}")
    out = os.path.join(WORKDIR, "report.md")
    with open(out, "w", encoding="utf-8") as fh:
        fh.write("# Songs named in music sections, pilot\n\n" + "\n".join(lines) + "\n")
    print("\n".join(l for l in lines if not l.startswith("  - ")))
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
