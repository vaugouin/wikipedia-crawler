"""Production facts pilot: casting candidates and production events, on about 600 English movie pages.

A Claude model reads the lead and the production sections of a film's Wikipedia page (production,
development, filming, casting...) and returns two lists:
- the casting that did not happen as released: actors offered a role, who declined it, auditioned,
  were considered, or were cast and then replaced (WIKIPEDIA-CRAWLER-032);
- the production events the text states: reshoots, director replaced, accident or death on set,
  troubled production... (WIKIPEDIA-CRAWLER-033).
Every row carries the clause that states it, and is kept only when that clause is really in the text.
Nothing is written to the database: the pilot measures what the rows look like, how often the cheap
model (Haiku 5.5) agrees with the reference (Sonnet 5.5), how many casting names a person link of the
page resolves, and what the full run would cost.

    uv run --with anthropic python production_facts_pilot.py parse dumpdata/production-pilot/sample-production-facts-pilot-YYYYMMDD.txt
    uv run --with anthropic python production_facts_pilot.py submit haiku-think   # Message Batches API, half price
    uv run --with anthropic python production_facts_pilot.py submit sonnet
    uv run --with anthropic python production_facts_pilot.py fetch haiku-think    # waits for the batch, saves the answers
    uv run --with anthropic python production_facts_pilot.py fetch sonnet
    uv run --with anthropic python production_facts_pilot.py report haiku-think,sonnet
    uv run --with anthropic python production_facts_pilot.py submit haiku-v2      # prompt v2, on the films where the two disagreed
    uv run --with anthropic python production_facts_pilot.py fetch haiku-v2
    uv run --with anthropic python production_facts_pilot.py report haiku-v2,sonnet

ANTHROPIC_API_KEY is read from the environment, else from the file named by --env.
Work files go to dumpdata/production-pilot/ (git-ignored).
"""

import argparse
import base64
import json
import os
import re
import sys
import time
from collections import Counter, defaultdict

WORKDIR = os.path.join("dumpdata", "production-pilot")
FILMS = os.path.join(WORKDIR, "films.jsonl")
LINKS = os.path.join(WORKDIR, "links.jsonl")

# model id, thinking, effort, max_tokens, price per million tokens (input, output) before the
# 50 % batch discount. The reception pilot of 2026-11-28 showed Haiku without thinking breaking
# the "explicit only" rules, so the thinking variant is the default candidate here.
MODELS = {
    "haiku": {"id": "claude-haiku-5-5", "thinking": {"type": "disabled"}, "effort": "low",
              "max_tokens": 3000, "price": (0.10, 0.50)},
    "haiku-think": {"id": "claude-haiku-5-5", "thinking": None, "effort": "high",
                    "max_tokens": 10000, "price": (0.10, 0.50)},
    "sonnet": {"id": "claude-sonnet-5-5", "thinking": None, "effort": "medium",
               "max_tokens": 10000, "price": (2.00, 10.00)},
    # Prompt v2 (SYSTEM_V2), run on the films where haiku-think and sonnet disagreed.
    "haiku-v2": {"id": "claude-haiku-5-5", "thinking": None, "effort": "high",
                 "max_tokens": 10000, "price": (0.10, 0.50), "prompt": "v2"},
}

STATUSES = ["offered", "declined", "auditioned", "considered", "replaced", "cast_instead"]
EVENTS = ["reshoots", "director_replaced", "uncredited_director", "troubled_production", "development_hell",
          "production_halted", "accident_on_set", "death_on_set", "over_budget", "improvised_dialogue",
          "shot_in_sequence", "practical_effects"]

SYSTEM = """You read the production history of a film in its English Wikipedia article. You receive the lead of the article and its sections on production, development, casting and filming.

Return two lists, with only what the text states in words. Most films give empty lists or a few rows. Empty lists are a normal answer.

General rules
- Explicit only. Every row needs a clause in the text that states it as a fact about this film. Never infer from what is merely plausible, from the cast list, or from what you know about the film outside the text.
- The clause must be about this film, not about its sequel, its remake or another film of the same people.
- For every row, give in "quote" the exact clause from the text that states it, copied word for word, without ellipsis and without correction. One clause is enough.

Casting candidates ("casting")
People who were in the running for a role and did not play it as released, or played it only after someone else. One row per person and role.
- person: the name as written in the text.
- character: the role as the text names it (the character, or "the lead", "the villain"); an empty string if the text names no role.
- status, one of:
  - offered: the role was offered to the person, and the text does not say what came of it.
  - declined: the person was offered the role, or approached for it, and turned it down or passed on it (scheduling conflicts included).
  - auditioned: the person auditioned, read or screen-tested for the role and did not get it.
  - considered: the producers or the director considered, wanted, or had the person in mind, or the person was attached to the role or in talks, and it did not happen.
  - replaced: the person was cast, started or was announced, and then left, was fired or was replaced before release.
  - cast_instead: the person who finally played the role, only when the text states it in the same passage as one of the rows above ("the role went to X instead"). Never list the regular cast otherwise.
- The people who played their role as released are not candidates. A director or writer attached to the film is not a casting candidate (see director_replaced).

Production events ("events")
- reshoots: the text says scenes were reshot, or additional photography took place after the main shoot.
- director_replaced: a director left or was fired and another took over. "detail": who replaced whom, in a few words.
- uncredited_director: someone directed part of the film without credit, or the credited director did not direct it all.
- troubled_production: the text calls the production troubled, difficult, chaotic or plagued by problems, or describes conflicts that disrupted the shoot. One difficult scene is not enough.
- development_hell: the text says the project spent years in development, or uses "development hell".
- production_halted: filming was suspended or shut down for a time. "detail": the cause (strike, pandemic, funding, illness).
- accident_on_set: someone was injured during filming. "detail": who, in a few words.
- death_on_set: someone died during production, on set or because of the shoot. "detail": who.
- over_budget: the text says the film went over budget or over schedule.
- improvised_dialogue: the text says much of the dialogue, or a notable scene, was improvised.
- shot_in_sequence: the text says the film was shot in chronological order.
- practical_effects: the text stresses that effects or stunts were done for real, without computer-generated imagery.
"detail" is a few words or an empty string. One row per event code, the clearest clause."""

# Prompt v2, after the pilot of 2026-12-01 (699 films, Haiku 5.5 against Sonnet 5.5). The errors
# read in the disagreements: animals counted as a death on set (The Hobbit), animators and directors
# listed as casting (Dumbo, Ridley Scott on Conan), a role in another film (Billy Crystal and Buzz
# Lightyear under Monsters, Inc.; Zac Efron and Footloose), a negation read as a fact ("was never
# offered to Peter Cushing"), a hurricane counted as an accident, "set to star" filed now as
# considered, now as replaced. Each rule below answers one of them.
SYSTEM_V2 = SYSTEM.replace(
    "- The people who played their role as released are not candidates. A director or writer attached to the film is not a casting candidate (see director_replaced).",
    """- The people who played their role as released are not candidates.
- Actors and voice actors only. A director, writer, producer, composer or animator who was approached, attached or replaced is never a casting row (a director who left goes to director_replaced, the others nowhere).
- The role must be a role in this film. A role the person turned down in another film to make this one, or a role in a sequel, a remake or an earlier version, gives no row.
- A negation gives no row: "the role was never offered to X", "X was not considered" state that nothing happened.
- When the text gives a list of names for one role ("X, Y and Z were considered for the part"), give one row per name.
- "Attached", "set to star", "announced", "cast" or "signed", and then the person is not in the film: replaced. "In talks", "approached", "wanted", "had in mind", "on the shortlist": considered, unless the text says the person turned it down (declined)."""
).replace(
    "- accident_on_set: someone was injured during filming. \"detail\": who, in a few words.",
    "- accident_on_set: a person (cast or crew) was injured during filming. Damage to sets or equipment, weather, illness and overwork are not accidents. \"detail\": who, in a few words."
).replace(
    "- death_on_set: someone died during production, on set or because of the shoot. \"detail\": who.",
    "- death_on_set: a person (cast or crew) died during production, on set or because of the shoot. Animals are not people: the death of animals gives no row. \"detail\": who."
).replace(
    "- reshoots: the text says scenes were reshot, or additional photography took place after the main shoot.",
    "- reshoots: the text says scenes were reshot, or additional photography took place after the main shoot. Re-editing, cuts after a test screening or rewrites alone are not reshoots."
)
# Prompt v3, after the judge pass of 2026-12-01 (Opus 5.5 on 50 films of sample A: Haiku v2 92 %
# precise, 76 % recall; Sonnet 79 %, 87 %). Half of Haiku's misses were cast_instead rows, the actor
# who finally played the role: already in the credits, so the status goes, and the name of who took
# the role becomes a field of the candidate row ("taken_by"), which keeps the pair for "who was
# first cast as Marty McFly". The other rules answer the judge's findings: retakes during the shoot
# are not reshoots, a shoot that stopped for good is not a pause, "reported as starring" then absent
# is replaced, a single incident is not a troubled production.

assert SYSTEM_V2.count("Actors and voice actors only") == 1 and "Animals are not people" in SYSTEM_V2 \
    and "are not accidents" in SYSTEM_V2 and "alone are not reshoots" in SYSTEM_V2

SCHEMA = {
    "type": "object",
    "properties": {
        "casting": {"type": "array", "items": {
            "type": "object",
            "properties": {"person": {"type": "string"},
                           "character": {"type": "string"},
                           "status": {"type": "string", "enum": STATUSES},
                           "quote": {"type": "string"}},
            "required": ["person", "character", "status", "quote"], "additionalProperties": False}},
        "events": {"type": "array", "items": {
            "type": "object",
            "properties": {"code": {"type": "string", "enum": EVENTS},
                           "detail": {"type": "string"},
                           "quote": {"type": "string"}},
            "required": ["code", "detail", "quote"], "additionalProperties": False}},
    },
    "required": ["casting", "events"],
    "additionalProperties": False,
}

SYSTEM_V3 = SYSTEM_V2.replace(
    "  - cast_instead: the person who finally played the role, only when the text states it in the same passage as one of the rows above (\"the role went to X instead\"). Never list the regular cast otherwise.\n",
    "- taken_by: the name of the person who finally played the role, when the text says so in the same passage (\"the role went to X instead\", \"X replaced Y\"); an empty string otherwise. The person who finally played the role never gets a row of their own.\n"
).replace(
    "- status, one of:",
    "- status, one of (the person who finally played the role is not a status, see taken_by):"
).replace(
    "\"Attached\", \"set to star\", \"announced\", \"cast\" or \"signed\", and then the person is not in the film: replaced.",
    "\"Attached\", \"set to star\", \"announced\", \"reported as starring\", \"cast\" or \"signed\", and then the person is not in the film: replaced."
).replace(
    "Re-editing, cuts after a test screening or rewrites alone are not reshoots.",
    "Additional filming after the main shoot counts (\"shoot an additional sequence\", \"returned to film\", patchwork filming). Retakes during the main shoot, re-editing, cuts after a test screening or rewrites alone are not reshoots."
).replace(
    "- production_halted: filming was suspended or shut down for a time.",
    "- production_halted: filming was suspended for a time and then resumed. A shoot or a project that stopped for good, or a pause in post-production, is not a halt."
).replace(
    "- troubled_production: the text calls the production troubled, difficult, chaotic or plagued by problems, or describes conflicts that disrupted the shoot. One difficult scene is not enough.",
    "- troubled_production: the text calls the production as a whole troubled, difficult, chaotic or plagued by problems, or describes conflicts that disrupted the shoot. A single incident (bad weather, one disagreement, one difficult scene, a funding scare) is not enough."
)
assert "taken_by: the name" in SYSTEM_V3 and "reported as starring" in SYSTEM_V3 and "patchwork filming" in SYSTEM_V3 \
    and "and then resumed" in SYSTEM_V3 and "A single incident" in SYSTEM_V3 and "cast_instead" not in SYSTEM_V3

# Prompt v3, French variant (2026-12-01), for the French movie pages that the English pass did not
# read. Same codes, same rules; the text is French, so the quote is copied in French, the names
# and the role as the French text writes them, and the detail is written in English like the
# English rows. The French wordings below are those the codes must catch.
SYSTEM_V3_FR = SYSTEM_V3.replace(
    "You read the production history of a film in its English Wikipedia article.",
    "You read the production history of a film in its French Wikipedia article."
).replace(
    "- For every row, give in \"quote\" the exact clause from the text that states it, copied word for word, without ellipsis and without correction. One clause is enough.",
    "- For every row, give in \"quote\" the exact clause from the text that states it, copied word for word in French, without translation, without ellipsis and without correction. One clause is enough.\n- The text is in French. Write \"person\", \"character\" and \"taken_by\" as the French text writes them, and \"detail\" in English."
) + """

French wordings
- declined: "a refusé le rôle", "a décliné l'offre", "a dû renoncer au rôle", "n'était pas disponible", "pour cause d'emploi du temps".
- offered: "le rôle a été proposé à", "on proposa le rôle à", without what came of it.
- considered: "pressenti", "envisagé", "le réalisateur pensait à", "avait été approché", "était en discussion", "en lice", "le choix s'était porté sur", and the person is not in the film.
- auditioned: "a passé une audition", "a auditionné", "a fait des essais", "bout d'essai", and did not get the role.
- replaced: "devait jouer", "devait interpréter", "était prévu", "avait été engagé", "avait signé", "a été remplacé par", "a été renvoyé", and the person is not in the film. "Le rôle revient finalement à X", "X le remplace": X goes to taken_by.
- "Autour du film" and "Anecdotes" sections mix production facts with trivia: read only the production facts, never the release, the box office or the cast list.
- reshoots: "scènes retournées", "retournages", "tournage de scènes supplémentaires" after the main shoot.
- director_replaced: "remplacé à la réalisation", "a quitté le projet" (a director), "reprend la réalisation".
- uncredited_director: "non crédité", "sans être crédité" for a director.
- troubled_production: "tournage difficile", "tournage chaotique", "tournage mouvementé", for the production as a whole.
- development_hell: "des années de développement", "projet longtemps resté dans les cartons", "longue gestation".
- production_halted: "tournage interrompu", "tournage suspendu", and then resumed.
- accident_on_set: "blessé pendant le tournage", "accident de tournage".
- death_on_set: "mort pendant le tournage", "décédé pendant le tournage".
- over_budget: "dépassement de budget", "dépassements budgétaires", "retard sur le planning".
- improvised_dialogue: "improvisé", "improvisation" for dialogue or a scene.
- shot_in_sequence: "tourné dans l'ordre chronologique".
- practical_effects: "sans effets numériques", "cascades réelles", "effets mécaniques"."""
assert "French Wikipedia article" in SYSTEM_V3_FR and "copied word for word in French" in SYSTEM_V3_FR

SCHEMA_V3 = json.loads(json.dumps(SCHEMA))
_cast = SCHEMA_V3["properties"]["casting"]["items"]
_cast["properties"]["status"]["enum"] = [s for s in STATUSES if s != "cast_instead"]
_cast["properties"]["taken_by"] = {"type": "string"}
_cast["required"].append("taken_by")

C_SAMPLE_MAX = 150  # sample C (rare-event titles) is capped, the hash keeps the draw stable


def clean(md):
    """Markdown of a section to plain text, as in reception_labels_pilot.py."""
    md = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", md)
    md = re.sub(r"\[([^\]]*)\]\((?:[^()]|\([^()]*\))*\)", r"\1", md)
    md = md.replace("*", "")
    return re.sub(r"\n{3,}", "\n\n", md).strip()


def parse(path):
    """Result file of sample-production-facts-pilot.sql to films.jsonl and links.jsonl.

    Text rows are `| sample | Qid | order | piece | base64 title | base64 piece |`; link rows are
    `| L | film Qid | person Qid | base64 anchor |`.
    """
    row = re.compile(r"^\| ([ABC]) +\| (Q\d+) +\| +(\d+) \| +(\d+) \| ([A-Za-z0-9+/=]*) *\| ([A-Za-z0-9+/=]+) *\|$")
    link = re.compile(r"^\| L +\| (Q\d+) +\| (Q\d+) +\| ([A-Za-z0-9+/=]+) *\|$")
    sections, samples, links = defaultdict(lambda: {"title": "", "pieces": {}}), {}, defaultdict(set)
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.rstrip("\n")
            m = row.match(line)
            if m:
                sample, qid, order, n, title, piece = m.groups()
                samples.setdefault(qid, sample)
                sec = sections[(qid, int(order))]
                sec["pieces"][int(n)] = piece
                if title:
                    sec["title"] = base64.b64decode(title).decode("utf-8", "replace")
                continue
            m = link.match(line)
            if m:
                film, person, anchor = m.groups()
                links[film].add((person, base64.b64decode(anchor).decode("utf-8", "replace")))
    films = defaultdict(list)
    for (qid, order), sec in sorted(sections.items()):
        raw = base64.b64decode("".join(p for _, p in sorted(sec["pieces"].items())))
        films[qid].append({"order": order, "title": sec["title"], "text": clean(raw.decode("utf-8", "replace"))})
    os.makedirs(WORKDIR, exist_ok=True)
    kept = Counter()
    with open(FILMS, "w", encoding="utf-8") as out:
        for qid, secs in sorted(films.items(), key=lambda kv: int(kv[0][1:])):
            if not any(s["order"] != 1 for s in secs):
                continue  # lead only: no production section survived the title filter
            if samples[qid] == "C" and kept["C"] >= C_SAMPLE_MAX:
                continue
            kept[samples[qid]] += 1
            out.write(json.dumps({"qid": qid, "sample": samples[qid], "sections": secs}, ensure_ascii=False) + "\n")
    with open(LINKS, "w", encoding="utf-8") as out:
        for film, pairs in links.items():
            out.write(json.dumps({"qid": film, "links": sorted(pairs)}, ensure_ascii=False) + "\n")
    print(f"{sum(kept.values())} films written to {FILMS}: {dict(kept)}; person links for {len(links)} films")


def load_films():
    with open(FILMS, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def load_links():
    if not os.path.exists(LINKS):
        return {}
    with open(LINKS, encoding="utf-8") as fh:
        return {r["qid"]: r["links"] for r in map(json.loads, fh)}


def film_text(film):
    return "\n\n".join(f"## {'Lead' if s['order'] == 1 else s['title']}\n{s['text']}" for s in film["sections"])


def client(envfile):
    import anthropic
    if not os.getenv("ANTHROPIC_API_KEY") and envfile:
        with open(envfile, encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("ANTHROPIC_API_KEY="):
                    os.environ["ANTHROPIC_API_KEY"] = line.split("=", 1)[1].strip().strip('"').strip("'")
    return anthropic.Anthropic()


def submit(name, envfile):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    cfg = MODELS[name]
    system = SYSTEM_V2 if cfg.get("prompt") == "v2" else SYSTEM
    films = load_films()
    if cfg.get("prompt") == "v2":
        # The rerun reads only the films where the two first models disagreed.
        subset = disagreements("haiku-think", "sonnet")
        films = [f for f in films if f["qid"] in subset]
    requests = []
    for film in films:
        params = dict(model=cfg["id"], max_tokens=cfg["max_tokens"], system=system,
                      output_config={"effort": cfg["effort"], "format": {"type": "json_schema", "schema": SCHEMA}},
                      messages=[{"role": "user", "content": film_text(film)}])
        if cfg["thinking"]:
            params["thinking"] = cfg["thinking"]
        requests.append(Request(custom_id=film["qid"], params=MessageCreateParamsNonStreaming(**params)))
    batch = client(envfile).messages.batches.create(requests=requests)
    with open(os.path.join(WORKDIR, f"batch-{name}.txt"), "w") as fh:
        fh.write(batch.id)
    print(f"{name}: batch {batch.id} created, {len(requests)} requests")


def fetch(name, envfile):
    c = client(envfile)
    with open(os.path.join(WORKDIR, f"batch-{name}.txt")) as fh:
        batch_id = fh.read().strip()
    while True:
        batch = c.messages.batches.retrieve(batch_id)
        if batch.processing_status == "ended":
            break
        print(f"{name}: {batch.processing_status}, {batch.request_counts.processing} still processing", flush=True)
        time.sleep(30)
    n = Counter()
    with open(os.path.join(WORKDIR, f"answers-{name}.jsonl"), "w", encoding="utf-8") as out:
        for result in c.messages.batches.results(batch_id):
            n[result.result.type] += 1
            rec = {"qid": result.custom_id, "status": result.result.type}
            if result.result.type == "succeeded":
                msg = result.result.message
                rec["stop_reason"] = msg.stop_reason
                rec["input_tokens"] = msg.usage.input_tokens
                rec["output_tokens"] = msg.usage.output_tokens
                text = next((b.text for b in msg.content if b.type == "text"), "")
                try:
                    rec["answer"] = json.loads(text)
                except ValueError:
                    rec["raw"] = text
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(f"{name}: {dict(n)}")


def norm(s):
    s = s.lower().replace("’", "'").replace("‘", "'").replace("“", '"').replace("”", '"')
    return re.sub(r"\s+", " ", s).strip(" .\"'")


def checked(film, answer):
    """Rows whose quote is in the film's text: casting keyed by (person, status), events by code."""
    text = norm(film_text(film))
    cast, events, dropped = {}, {}, 0
    for row in answer.get("casting", []):
        if not row["quote"] or norm(row["quote"]) not in text:
            dropped += 1
            continue
        cast.setdefault((norm(row["person"]), row["status"]), row)
    for row in answer.get("events", []):
        if not row["quote"] or norm(row["quote"]) not in text:
            dropped += 1
            continue
        events.setdefault(row["code"], row)
    return cast, events, dropped


def resolved(person, links):
    """True when the name matches the anchor of a person link of the page (full name, or the
    surname alone when a single linked person carries it)."""
    p = norm(person)
    anchors = [norm(a) for _, a in links]
    if p in anchors:
        return True
    last = p.split(" ")[-1]
    return sum(1 for a in anchors if a.split(" ")[-1] == last) == 1


def disagreements(first, second):
    """Qids of the films where the two models' checked rows differ (casting persons and statuses,
    or event codes)."""
    films = {f["qid"]: f for f in load_films()}
    a, b = load_answers(first), load_answers(second)
    out = set()
    for q in set(a) & set(b):
        if "answer" not in a[q] or "answer" not in b[q]:
            out.add(q)
            continue
        ca, ea, _ = checked(films[q], a[q]["answer"])
        cb, eb, _ = checked(films[q], b[q]["answer"])
        if set(ca) != set(cb) or set(ea) != set(eb):
            out.add(q)
    return out


def load_answers(name):
    path = os.path.join(WORKDIR, f"answers-{name}.jsonl")
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as fh:
        return {r["qid"]: r for r in map(json.loads, fh)}


def report(only=None):
    films = {f["qid"]: f for f in load_films()}
    links = load_links()
    results, lines = {}, []
    say = lines.append
    for name, cfg in MODELS.items():
        answers = load_answers(name) if not only or name in only else {}
        if not answers:
            continue
        ok = {q: r for q, r in answers.items() if "answer" in r}
        tin = sum(r.get("input_tokens", 0) for r in answers.values())
        tout = sum(r.get("output_tokens", 0) for r in answers.values())
        cost = (tin * cfg["price"][0] + tout * cfg["price"][1]) / 1e6 / 2
        per, drops, given = {}, 0, 0
        for q, r in ok.items():
            c, e, d = checked(films[q], r["answer"])
            per[q] = (c, e)
            drops += d
            given += len(r["answer"]["casting"]) + len(r["answer"]["events"])
        results[name] = per
        ncast = sum(len(c) for c, _ in per.values())
        nres = sum(1 for q, (c, _) in per.items() for (p, _s) in c if resolved(p, links.get(q, [])))
        say(f"## {name} ({cfg['id']})\n")
        say(f"- Answers: {len(ok)} usable of {len(answers)} "
            f"({Counter(r.get('stop_reason') or r['status'] for r in answers.values()).most_common()})")
        say(f"- Tokens: {tin:,} in, {tout:,} out, {tin // max(1, len(answers))} in and "
            f"{tout // max(1, len(answers))} out per film. Batch cost: ${cost:.3f}, "
            f"${cost / max(1, len(answers)) * 1000:.2f} per 1,000 films")
        say(f"- Rows given: {given}, dropped by the quote check: {drops}")
        say(f"- Films with a casting row: {sum(1 for c, _ in per.values() if c)}, with an event: "
            f"{sum(1 for _, e in per.values() if e)}")
        say(f"- Casting rows: {ncast}, of which {nres} ({nres / max(1, ncast):.0%}) match a person link of the page")
        for kind in sorted({f['sample'] for f in films.values()}):
            qs = [q for q in per if films[q]["sample"] == kind]
            say(f"- sample {kind}: {len(qs)} films, {sum(1 for q in qs if per[q][0])} with casting, "
                f"{sum(1 for q in qs if per[q][1])} with an event")
        say("")
    if not results:
        sys.exit("no answers yet")
    names = list(results)
    two = len(names) == 2
    say("## Rows per model (films, after the quote check)\n")
    say("| Row | " + " | ".join(names) + (f" | both | {names[0]} only | {names[1]} only |" if two else " |"))
    say("|---|" + "---|" * (len(names) + (3 if two else 0)))
    keys = [("casting", s) for s in STATUSES] + [("event", e) for e in EVENTS]
    for kind, code in keys:
        if kind == "casting":
            sets = [{(q, p) for q, (c, _) in results[n].items() for (p, s) in c if s == code} for n in names]
        else:
            sets = [{q for q, (_, e) in results[n].items() if code in e} for n in names]
        row = f"| {kind} {code} | " + " | ".join(str(len(s)) for s in sets)
        if two:
            row += f" | {len(sets[0] & sets[1])} | {len(sets[0] - sets[1])} | {len(sets[1] - sets[0])}"
        say(row + " |")
    say("")
    if two:
        a, b = results[names[0]], results[names[1]]
        common = sorted(set(a) & set(b), key=lambda q: int(q[1:]))
        pa = {(q, p) for q in common for (p, _s) in a[q][0]}
        pb = {(q, p) for q in common for (p, _s) in b[q][0]}
        say(f"Casting persons named by both: {len(pa & pb)}, {names[0]} only {len(pa - pb)}, {names[1]} only {len(pb - pa)}.")
        same_e = sum(1 for q in common if set(a[q][1]) == set(b[q][1]))
        say(f"Same set of events on {same_e} of {len(common)} films ({same_e / max(1, len(common)):.0%}).\n")
        say("## Disagreements (first 80 films)\n")
        shown = 0
        for q in common:
            ca, ea = a[q]
            cb, eb = b[q]
            if set(ca) == set(cb) and set(ea) == set(eb):
                continue
            shown += 1
            if shown > 80:
                break
            lead = films[q]["sections"][0]["text"][:90].replace("\n", " ")
            say(f"### {q}: {lead}\n")
            for n, (c1, e1), (c2, e2) in ((names[0], a[q], b[q]), (names[1], b[q], a[q])):
                for key in sorted(set(c1) - set(c2)):
                    r = c1[key]
                    say(f"- {n} only, casting **{r['status']}** {r['person']} ({r['character']}): \"{r['quote']}\"")
                for code in sorted(set(e1) - set(e2)):
                    r = e1[code]
                    say(f"- {n} only, event **{code}** ({r['detail']}): \"{r['quote']}\"")
            say("")
    say("## Sample of rows (first model)\n")
    first = results[names[0]]
    for code in STATUSES:
        rows = [(q, r) for q, (c, _) in first.items() for (p, s), r in c.items() if s == code][:5]
        for q, r in rows:
            say(f"- casting **{code}** {q} {r['person']} ({r['character']}): \"{r['quote']}\"")
    for code in EVENTS:
        rows = [(q, e[code]) for q, (_, e) in first.items() if code in e][:4]
        for q, r in rows:
            say(f"- event **{code}** {q} ({r['detail']}): \"{r['quote']}\"")
    out = os.path.join(WORKDIR, f"report{'-' + '-vs-'.join(only) if only else ''}.md")
    with open(out, "w", encoding="utf-8") as fh:
        fh.write("# Production facts pilot\n\n" + "\n".join(lines) + "\n")
    print(f"report written to {out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["parse", "submit", "fetch", "report"])
    ap.add_argument("arg", nargs="?", help="result file for parse, model name (haiku, haiku-think, sonnet) for submit and fetch, two names joined by a comma for report")
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"),
                    help="file holding ANTHROPIC_API_KEY when the environment does not")
    args = ap.parse_args()
    if args.command == "parse":
        parse(args.arg)
    elif args.command == "submit":
        submit(args.arg, args.env)
    elif args.command == "fetch":
        fetch(args.arg, args.env)
    else:
        report(args.arg.split(",") if args.arg else None)
