"""Critical reception labels, pilot on about 500 English movie pages.

A Claude model reads the lead and the reception, box office, legacy and controversy sections of
a film's Wikipedia page and returns the labels the text states in words, each with the sentence
that states it. A label is kept only when its quoted sentence is really in the text.
Nothing is written to the database: the pilot measures what the labels look like, how often the
cheap model (Haiku 5.5) agrees with the reference (Sonnet 5.5), and what the full run would cost.

    uv run --with anthropic python reception_labels_pilot.py parse doc/sql/sample-reception-labels-pilot-YYYYMMDD.txt
    uv run --with anthropic python reception_labels_pilot.py submit haiku     # Message Batches API, half price
    uv run --with anthropic python reception_labels_pilot.py submit sonnet
    uv run --with anthropic python reception_labels_pilot.py fetch haiku      # waits for the batch, saves the answers
    uv run --with anthropic python reception_labels_pilot.py fetch sonnet
    uv run --with anthropic python reception_labels_pilot.py report

ANTHROPIC_API_KEY is read from the environment, else from the file named by --env.
Work files go to dumpdata/reception-pilot/ (git-ignored).
"""

import argparse
import base64
import json
import os
import re
import sys
import time
from collections import Counter, defaultdict

WORKDIR = os.path.join("dumpdata", "reception-pilot")
FILMS = os.path.join(WORKDIR, "films.jsonl")

# model id, thinking, effort, max_tokens, price per million tokens (input, output) before the
# 50 % batch discount. Haiku 5.5 thinks by default and thinking is billed as output: it is
# switched off, the task being extraction. Sonnet 5.5 refuses "disabled" and keeps its default.
MODELS = {
    "haiku": {"id": "claude-haiku-5-5", "thinking": {"type": "disabled"}, "effort": "low",
              "max_tokens": 2000, "price": (0.10, 0.50)},
    # Same Haiku with its default adaptive thinking: the pilot of 2026-11-28 showed that without
    # thinking it labels from one critic's opinion or from Metacritic's wording, against the rules.
    "haiku-think": {"id": "claude-haiku-5-5", "thinking": None, "effort": "high",
                    "max_tokens": 8000, "price": (0.10, 0.50)},
    "sonnet": {"id": "claude-sonnet-5-5", "thinking": None, "effort": "medium",
               "max_tokens": 8000, "price": (2.00, 10.00)},
}

CRITICS_SCALE = ["critics_panned", "critics_negative", "critics_mixed", "critics_positive", "critics_acclaimed"]
LABELS = CRITICS_SCALE + ["critics_polarized", "box_office_hit", "box_office_bomb", "box_office_record",
                          "cult", "notoriously_bad", "reappraised", "reputation_declined",
                          "controversial", "banned", "censored"]
CINEMASCORE = ["A+", "A", "A-", "B+", "B", "B-", "C+", "C", "C-", "D+", "D", "D-", "F"]

SYSTEM = """You label films from the text of their English Wikipedia article. You receive the lead of the article and, when the article has them, its sections on reception, box office, legacy and controversies.

Return the labels that the text states in words, and only those. Most films get no label, or one or two. An empty list is a normal answer.

General rules
- Explicit only. A label needs a sentence in the text that states it as a fact about the film. Never derive a label from a Rotten Tomatoes percentage, a Metacritic score (including Metacritic's own wording such as "indicating generally favorable reviews"), a CinemaScore grade, box office figures, a list of awards, or the tone of the reviews quoted.
- One critic is not the critics. The opinion of a single reviewer, however harsh or enthusiastic, gives no label. The sentence must sum up the reception as a whole ("received positive reviews", "was panned by critics").
- The sentence must be about this film, not about its sequel, its remake, its director or another film mentioned in the text.
- For every label, give in "quote" the exact sentence or clause from the text that states it, copied word for word, without ellipsis and without correction. One clause is enough.

Critics at release (at most one of the five)
The summary of the reviews the film received when it came out. If the text only says how the film is regarded today, give no critics label and look at the legacy labels.
- critics_acclaimed: "critical acclaim", "critically acclaimed", "universal acclaim", "widespread acclaim", "rave reviews", "overwhelmingly positive reviews".
- critics_positive: "positive reviews", "generally positive", "favorable reviews", "well received by critics", "mostly positive".
- critics_mixed: "mixed reviews", "mixed reception", "mixed-to-positive", "mixed-to-negative", "lukewarm reviews".
- critics_negative: "negative reviews", "generally negative", "unfavorable reviews", "poorly received by critics".
- critics_panned: "panned", "universally negative", "overwhelmingly negative", "savaged by critics", "critical failure".
When the text gives two different summaries, keep the one that describes the release, and prefer the lead. "detail": the scope when the text limits it (for instance "in France", "from Western critics"), else an empty string.
- critics_polarized (can come with one of the five, or alone): the text says the critics were divided or the film polarized critics. Not the same as mixed reviews.

Box office
- box_office_hit: the text calls the film a commercial success, a box office success, a hit or a blockbuster.
- box_office_bomb: the text calls it a box office bomb, flop, failure or disappointment, or a commercial failure.
- box_office_record: the text says the film was the highest-grossing film of something, or broke a named box office record. "detail": the scope in a few words ("highest-grossing film of 1997", "highest-grossing Tamil film at the time").
"The film grossed $X against a budget of $Y" gives no label, whatever the figures.

Legacy (how the film is regarded later)
- cult: the text says the film has a cult following, became a cult film or a cult classic. Not when one critic says it deserves that status, and not other senses of the word (a religious cult, "the cult of celebrity").
- notoriously_bad: the text says the film is considered one of the worst films ever made, or is known as "so bad it's good". Bad reviews or Golden Raspberry nominations alone are not enough.
- reappraised: the text says the film's reputation improved with time compared with its first reception (reappraised, re-evaluated, later regarded as a classic after a poor first reception, vindicated).
- reputation_declined: the text says the film is regarded less well today than at its release.

Events
- controversial: the film itself caused a public controversy, protests, a boycott or a legal dispute over its content or its release. "detail": one of violence, sex, religion, politics, race, history, production, legal, other.
- banned: the text says the film was banned or refused a release in a country or a region. "detail": the countries or regions, separated by commas.
- censored: the text says censors or a ratings board required cuts or changes for the film to be released. "detail": the countries, separated by commas.
For the other labels, "detail" is an empty string.

Scores
Separately from the labels, copy these numbers when the text gives them, else null: the Rotten Tomatoes approval percentage and the number of reviews it is based on, the Metacritic score out of 100, the CinemaScore grade."""

# French pages (2026-12-01). A label holds whatever the language of the page, so the French pass only
# adds what the English one did not find (reception_labels.py, --lang fr). Same labels and rules; the
# prompt says the text is French, gives the French wordings of each label, keeps "detail" in English
# (the countries of a ban go through reception_countries.py, and every other detail is shown next to
# the English ones), and adds the two traps of French pages: the age ratings of the French board,
# which are neither a ban nor cuts, and a reception described for the French press only.
SYSTEM_FR = SYSTEM.replace(
    "You label films from the text of their English Wikipedia article.",
    "You label films from the text of their French Wikipedia article. The text is in French."
) + """

French wordings
The text is in French: copy the quote in French, word for word. "detail" is always written in English (country names in English).
- critics_acclaimed: "acclamé par la critique", "salué unanimement", "accueil critique dithyrambique", "triomphe critique".
- critics_positive: "accueil critique positif", "accueil favorable", "bien accueilli par la critique", "critiques élogieuses".
- critics_mixed: "accueil mitigé", "critiques mitigées", "accueil critique contrasté" (but "la critique est partagée" or "divise la critique" is critics_polarized).
- critics_negative: "accueil critique négatif", "défavorable", "mal accueilli par la critique".
- critics_panned: "éreinté par la critique", "descendu", "massacré par la critique", "échec critique".
- box_office_hit: "succès commercial", "succès au box-office", "succès public", "carton". The number of admissions ("entrées") alone gives no label.
- box_office_bomb: "échec commercial", "échec au box-office", "four", "flop", "bide".
- box_office_record: "record d'entrées", "plus gros succès de l'année", "film le plus vu".
- cult: "film culte", "statut culte", "devenu culte".
- notoriously_bad: "nanar", "navet", "l'un des pires films de l'histoire".
- reappraised: "réévalué", "réhabilité", "redécouvert", "considéré aujourd'hui comme un classique" after a poor first reception.
- controversial: "polémique", "controverse", "scandale", "boycott", "procès".
- banned and censored: "interdit", "censuré", "coupes exigées". An age rating of the French board ("interdit aux moins de 12, 16 ou 18 ans") or of another board is neither a ban nor cuts: no label, unless the text says the film was cut or refused a release.

French press only
French pages often describe the reception by the French press ("la critique française", "en France"). Give the critics verdict as usual, and set "detail" to "in France" when the text limits the verdict to the French press."""

SCHEMA = {
    "type": "object",
    "properties": {
        "labels": {"type": "array", "items": {
            "type": "object",
            "properties": {"code": {"type": "string", "enum": LABELS},
                           "detail": {"type": "string"},
                           "quote": {"type": "string"}},
            "required": ["code", "detail", "quote"], "additionalProperties": False}},
        "rotten_tomatoes_pct": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
        "rotten_tomatoes_reviews": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
        "metacritic_score": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
        "cinemascore": {"anyOf": [{"type": "string", "enum": CINEMASCORE}, {"type": "null"}]},
    },
    "required": ["labels", "rotten_tomatoes_pct", "rotten_tomatoes_reviews", "metacritic_score", "cinemascore"],
    "additionalProperties": False,
}
SCORES = ["rotten_tomatoes_pct", "rotten_tomatoes_reviews", "metacritic_score", "cinemascore"]

RECEPTION_TITLE = re.compile(r"recep|critic|respon|review|box office", re.I)


def clean(md):
    """Markdown of a section to plain text: the model must quote sentences a script can find
    again, and link targets ([bomb](Box-office_bomb)) cost tokens without carrying a verdict."""
    md = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", md)
    md = re.sub(r"\[([^\]]*)\]\((?:[^()]|\([^()]*\))*\)", r"\1", md)
    md = md.replace("*", "")
    return re.sub(r"\n{3,}", "\n\n", md).strip()


def parse(path, limit_lead_only=50):
    """Result file of sample-reception-labels-pilot.sql to films.jsonl.

    Rows are `| sample | Qid | order | piece | base64 title | base64 piece |`; the pieces of a
    section are joined before decoding (a piece boundary can fall inside a UTF-8 character).
    """
    row = re.compile(r"^\| ([AB]) +\| (Q\d+) +\| +(\d+) \| +(\d+) \| ([A-Za-z0-9+/=]*) *\| ([A-Za-z0-9+/=]+) *\|$")
    sections, samples = defaultdict(lambda: {"title": "", "pieces": {}}), {}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            m = row.match(line.rstrip("\n"))
            if not m:
                continue
            sample, qid, order, n, title, piece = m.groups()
            samples.setdefault(qid, sample)
            sec = sections[(qid, int(order))]
            sec["pieces"][int(n)] = piece
            if title:
                sec["title"] = base64.b64decode(title).decode("utf-8", "replace")
    films = defaultdict(list)
    for (qid, order), sec in sorted(sections.items()):
        raw = base64.b64decode("".join(p for _, p in sorted(sec["pieces"].items())))
        films[qid].append({"order": order, "title": sec["title"], "text": clean(raw.decode("utf-8", "replace"))})
    os.makedirs(WORKDIR, exist_ok=True)
    kept = Counter()
    with open(FILMS, "w", encoding="utf-8") as out:
        for qid, secs in sorted(films.items(), key=lambda kv: int(kv[0][1:])):
            has_reception = any(s["order"] != 1 and RECEPTION_TITLE.search(s["title"]) for s in secs)
            kind = samples[qid] + ("" if samples[qid] == "B" else "-reception" if has_reception else "-lead-only")
            if kind == "A-lead-only" and kept[kind] >= limit_lead_only:
                continue
            kept[kind] += 1
            out.write(json.dumps({"qid": qid, "sample": kind, "sections": secs}, ensure_ascii=False) + "\n")
    print(f"{sum(kept.values())} films written to {FILMS}: {dict(kept)}")


def load_films():
    with open(FILMS, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def film_text(film):
    parts = []
    for s in film["sections"]:
        title = "Lead" if s["order"] == 1 else s["title"]
        parts.append(f"## {title}\n{s['text']}")
    return "\n\n".join(parts)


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
    requests = []
    for film in load_films():
        params = dict(model=cfg["id"], max_tokens=cfg["max_tokens"], system=SYSTEM,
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
    """The labels whose quote is in the film's text, and the number of labels dropped.

    At most one label of the critics scale is kept (the first one given).
    """
    text = norm(film_text(film))
    kept, dropped, scale_seen = {}, 0, False
    for lab in answer.get("labels", []):
        if not lab["quote"] or norm(lab["quote"]) not in text:
            dropped += 1
            continue
        if lab["code"] in CRITICS_SCALE:
            if scale_seen:
                dropped += 1
                continue
            scale_seen = True
        kept.setdefault(lab["code"], lab)
    return kept, dropped


def load_answers(name):
    path = os.path.join(WORKDIR, f"answers-{name}.jsonl")
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as fh:
        return {r["qid"]: r for r in map(json.loads, fh)}


def report(only=None):
    films = {f["qid"]: f for f in load_films()}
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
            per[q], d = checked(films[q], r["answer"])
            drops += d
            given += len(r["answer"]["labels"])
        results[name] = (ok, per)
        say(f"## {name} ({cfg['id']})\n")
        say(f"- Answers: {len(ok)} usable of {len(answers)} "
            f"({Counter(r.get('stop_reason') or r['status'] for r in answers.values()).most_common()})")
        say(f"- Tokens: {tin:,} in, {tout:,} out, {tin // max(1, len(answers))} in and "
            f"{tout // max(1, len(answers))} out per film. Batch cost: ${cost:.3f}, "
            f"${cost / max(1, len(answers)) * 1000:.2f} per 1,000 films")
        say(f"- Labels given: {given}, dropped by the quote check or the one-verdict rule: {drops}")
        say(f"- Films with at least one label: {sum(1 for v in per.values() if v)}\n")
        for kind in sorted({f['sample'] for f in films.values()}):
            qs = [q for q in per if films[q]["sample"] == kind]
            say(f"- {kind}: {len(qs)} films, {sum(1 for q in qs if per[q])} labeled, "
                f"{sum(1 for q in qs if any(c in per[q] for c in CRITICS_SCALE))} with a critics verdict, "
                f"{sum(1 for q in qs if ok[q]['answer']['rotten_tomatoes_pct'] is not None)} with a Rotten Tomatoes score")
        say("")
    if not results:
        sys.exit("no answers yet")
    names = list(results)
    say("## Labels per model (films, after the quote check)\n")
    say("| Label | " + " | ".join(names) + (f" | both | {names[0]} only | {names[1]} only |" if len(names) == 2 else " |"))
    say("|---|" + "---|" * (len(names) + (3 if len(names) == 2 else 0)))
    for code in LABELS:
        sets = [{q for q, labs in results[n][1].items() if code in labs} for n in names]
        row = f"| {code} | " + " | ".join(str(len(s)) for s in sets)
        if len(names) == 2:
            row += f" | {len(sets[0] & sets[1])} | {len(sets[0] - sets[1])} | {len(sets[1] - sets[0])}"
        say(row + " |")
    say("")
    if len(names) == 2:
        a, b = results[names[0]][1], results[names[1]][1]
        common = sorted(set(a) & set(b), key=lambda q: int(q[1:]))
        same = sum(1 for q in common if set(a[q]) == set(b[q]))
        say(f"Same set of labels on {same} of {len(common)} films ({same / max(1, len(common)):.0%}).\n")
        oa, ob = results[names[0]][0], results[names[1]][0]
        for s in SCORES:
            both = [q for q in common if oa[q]["answer"][s] is not None or ob[q]["answer"][s] is not None]
            eq = sum(1 for q in both if oa[q]["answer"][s] == ob[q]["answer"][s])
            say(f"- {s}: given by at least one model on {len(both)} films, identical on {eq}")
        say("\n## Disagreements\n")
        for q in common:
            if set(a[q]) == set(b[q]):
                continue
            lead = films[q]["sections"][0]["text"][:90].replace("\n", " ")
            say(f"### {q}: {lead}\n")
            for n, per in ((names[0], a), (names[1], b)):
                for code in sorted(set(per[q]) - set((b if per is a else a)[q])):
                    lab = per[q][code]
                    say(f"- {n} only, **{code}** ({lab['detail']}): \"{lab['quote']}\"")
            say("")
    say("## Sample of labels (first model)\n")
    first = results[names[0]][1]
    for code in LABELS:
        shown = [(q, labs[code]) for q, labs in first.items() if code in labs][:4]
        for q, lab in shown:
            say(f"- **{code}** {q} ({lab['detail']}): \"{lab['quote']}\"")
    out = os.path.join(WORKDIR, f"report{'-' + '-vs-'.join(only) if only else ''}.md")
    with open(out, "w", encoding="utf-8") as fh:
        fh.write("# Reception labels pilot\n\n" + "\n".join(lines) + "\n")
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
