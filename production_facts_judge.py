"""Production facts pilot, judge pass: Claude Opus 5.5 grades the rows of Haiku (prompt v2) and Sonnet.

Fifty films of sample A (drawn at random among the pages that have a production section) that
gave at least one row to one of the first two models. Haiku with prompt v2 is run on those of the
fifty it has not read yet. Opus then reads each film's text with the union of the rows of both
models, anonymised, grades every row (correct, correct with another status, wrong) and lists what
both missed. The report gives each model's precision and its recall against everything Opus found
correct.

    uv run --with anthropic python production_facts_judge.py select
    uv run --with anthropic python production_facts_judge.py extract   # Haiku v3, and v2 where missing, on the fifty films
    uv run --with anthropic python production_facts_judge.py judge     # Opus 5.5, Message Batches API
    uv run --with anthropic python production_facts_judge.py report

Work files go to dumpdata/production-pilot/ (git-ignored), next to those of production_facts_pilot.py.
"""

import argparse
import json
import os
import time
import zlib
from collections import Counter

import production_facts_pilot as pilot

N_FILMS = 50
SELECTED = os.path.join(pilot.WORKDIR, "judge-films.json")
V2_EXTRA = "haiku-v2-judge"       # answers file of the Haiku v2 run on the films it had not read
JUDGE = {"id": "claude-opus-5-5", "effort": "high", "max_tokens": 16000, "price": (4.00, 20.00)}
# Second pass (prompt v3): the three runs are graded together under the v3 rules, and the rows of
# the dropped status cast_instead are left out of every model, so recall compares like with like.
MODELS = ("haiku-v2", "haiku-v3", "sonnet")
JUDGE_NAME = "judge-opus-v3"

JUDGE_SYSTEM = """You check facts extracted from the production history of a film in its English Wikipedia article. You receive the text (the lead and the production sections), the rules the extractors followed, and a numbered list of candidate rows. Each row is either a casting candidate (person, character, status) or a production event (code, detail), with the clause the extractor quoted.

Grade every row against the text and the rules:
- correct: the text states it, and the status or code is the right one under the rules.
- wrong_status: the person really belongs in the casting list for this film, but under another status; give that status in "better".
- wrong: the text does not state it, or the rules exclude it (another film, a crew member, a negation, an animal, a single minor incident called a troubled production...).
Judge only from the text, never from what you know about the film. Keep "reason" to a few words.

Then list in "missed" the rows the rules call for that no candidate covers: casting candidates (a person not in the list, or in the list only under a wrong status does not count as missed) and events. Give the clause that states each one, copied word for word.

The extractors' rules follow.

"""

JUDGE_SCHEMA = {
    "type": "object",
    "properties": {
        "grades": {"type": "array", "items": {
            "type": "object",
            "properties": {"id": {"type": "integer"},
                           "verdict": {"type": "string", "enum": ["correct", "wrong_status", "wrong"]},
                           "better": {"type": "string"},
                           "reason": {"type": "string"}},
            "required": ["id", "verdict", "better", "reason"], "additionalProperties": False}},
        "missed": {"type": "array", "items": {
            "type": "object",
            "properties": {"kind": {"type": "string", "enum": ["casting", "event"]},
                           "what": {"type": "string"},
                           "status_or_code": {"type": "string"},
                           "quote": {"type": "string"}},
            "required": ["kind", "what", "status_or_code", "quote"], "additionalProperties": False}},
    },
    "required": ["grades", "missed"],
    "additionalProperties": False,
}


def films_by_qid():
    return {f["qid"]: f for f in pilot.load_films()}


def rows_of(film, answer):
    """Checked rows as hashable keys: ('casting', person, status) or ('event', code)."""
    cast, events, _ = pilot.checked(film, answer)
    out = {("casting", p, s): r for (p, s), r in cast.items() if s != "cast_instead"}
    out.update({("event", c): r for c, r in events.items()})
    return out


def select():
    films = films_by_qid()
    a, b = pilot.load_answers("haiku-think"), pilot.load_answers("sonnet")
    pool = []
    for q, f in films.items():
        if f["sample"] != "A" or "answer" not in a.get(q, {}) or "answer" not in b.get(q, {}):
            continue
        if rows_of(f, a[q]["answer"]) or rows_of(f, b[q]["answer"]):
            pool.append(q)
    pool.sort(key=lambda q: zlib.crc32(q.encode()))
    chosen = sorted(pool[:N_FILMS], key=lambda q: int(q[1:]))
    with open(SELECTED, "w") as fh:
        json.dump(chosen, fh)
    print(f"{len(pool)} sample-A films with at least one row; {len(chosen)} chosen, saved to {SELECTED}")


def load_selected():
    with open(SELECTED) as fh:
        return json.load(fh)


def v2_answers():
    """Haiku v2 answers: the rerun on the disagreements plus the judge's own run."""
    out = dict(pilot.load_answers("haiku-v2"))
    out.update(pilot.load_answers(V2_EXTRA))
    return out


def run_batch(requests, envfile, name):
    c = pilot.client(envfile)
    batch = c.messages.batches.create(requests=requests)
    print(f"{name}: batch {batch.id} created, {len(requests)} requests", flush=True)
    while True:
        batch = c.messages.batches.retrieve(batch.id)
        if batch.processing_status == "ended":
            break
        print(f"{name}: {batch.processing_status}, {batch.request_counts.processing} still processing", flush=True)
        time.sleep(30)
    n = Counter()
    with open(os.path.join(pilot.WORKDIR, f"answers-{name}.jsonl"), "w", encoding="utf-8") as out:
        for result in c.messages.batches.results(batch.id):
            n[result.result.type] += 1
            rec = {"qid": result.custom_id, "status": result.result.type}
            if result.result.type == "succeeded":
                msg = result.result.message
                rec.update(stop_reason=msg.stop_reason, input_tokens=msg.usage.input_tokens,
                           output_tokens=msg.usage.output_tokens)
                text = next((b.text for b in msg.content if b.type == "text"), "")
                try:
                    rec["answer"] = json.loads(text)
                except ValueError:
                    rec["raw"] = text
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(f"{name}: {dict(n)}")


def extract(envfile):
    """Haiku v3 on the selected films (answers-haiku-v3.jsonl); Haiku v2 on those it had not read."""
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    films, cfg = films_by_qid(), pilot.MODELS["haiku-v2"]
    for name, system, schema, done in (
            (V2_EXTRA, pilot.SYSTEM_V2, pilot.SCHEMA, v2_answers()),
            ("haiku-v3", pilot.SYSTEM_V3, pilot.SCHEMA_V3, pilot.load_answers("haiku-v3"))):
        requests = []
        for q in load_selected():
            if "answer" in done.get(q, {}):
                continue
            params = dict(model=cfg["id"], max_tokens=cfg["max_tokens"], system=system,
                          output_config={"effort": cfg["effort"], "format": {"type": "json_schema", "schema": schema}},
                          messages=[{"role": "user", "content": pilot.film_text(films[q])}])
            requests.append(Request(custom_id=q, params=MessageCreateParamsNonStreaming(**params)))
        if requests:
            run_batch(requests, envfile, name)
        else:
            print(f"{name}: every selected film already read")


def candidates(film, answers):
    """Union of the rows of both models, numbered; which model gave each one."""
    union = {}
    for name in MODELS:
        for key, row in rows_of(film, answers[name]["answer"]).items():
            union.setdefault(key, {"row": row, "by": set()})["by"].add(name)
    return [(i + 1, key, v["row"], v["by"]) for i, (key, v) in enumerate(sorted(union.items(), key=lambda kv: kv[0]))]


def candidate_text(cands):
    lines = []
    for i, key, row, _ in cands:
        if key[0] == "casting":
            taken = f" | taken by: {row['taken_by']}" if row.get("taken_by") else ""
            lines.append(f"{i}. casting: {row['person']} | character: {row['character'] or '-'} | status: {row['status']}{taken} | quote: \"{row['quote']}\"")
        else:
            lines.append(f"{i}. event: {row['code']} | detail: {row['detail'] or '-'} | quote: \"{row['quote']}\"")
    return "\n".join(lines) or "(no candidate row)"


def all_answers():
    return {"haiku-v2": v2_answers(), "haiku-v3": pilot.load_answers("haiku-v3"), "sonnet": pilot.load_answers("sonnet")}


def judge(envfile):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    films, ans = films_by_qid(), all_answers()
    requests = []
    for q in load_selected():
        if any("answer" not in ans[m].get(q, {}) for m in MODELS):
            print(f"{q}: an answer is missing, skipped")
            continue
        cands = candidates(films[q], {m: ans[m][q] for m in MODELS})
        user = f"# Text\n\n{pilot.film_text(films[q])}\n\n# Candidate rows\n\n{candidate_text(cands)}"
        params = dict(model=JUDGE["id"], max_tokens=JUDGE["max_tokens"], system=JUDGE_SYSTEM + pilot.SYSTEM_V3,
                      output_config={"effort": JUDGE["effort"], "format": {"type": "json_schema", "schema": JUDGE_SCHEMA}},
                      messages=[{"role": "user", "content": user}])
        requests.append(Request(custom_id=q, params=MessageCreateParamsNonStreaming(**params)))
    run_batch(requests, envfile, JUDGE_NAME)


def report():
    films, ans = films_by_qid(), all_answers()
    verdicts = pilot.load_answers(JUDGE_NAME)
    tin = sum(r.get("input_tokens", 0) for r in verdicts.values())
    tout = sum(r.get("output_tokens", 0) for r in verdicts.values())
    cost = (tin * JUDGE["price"][0] + tout * JUDGE["price"][1]) / 1e6 / 2
    stats = {m: Counter() for m in MODELS}
    kinds = {m: Counter() for m in MODELS}
    good_total, missed_total, lines, judged = 0, Counter(), [], 0
    say = lines.append
    examples = []
    for q in load_selected():
        v = verdicts.get(q, {})
        if "answer" not in v:
            continue
        judged += 1
        cands = candidates(films[q], {m: ans[m][q] for m in MODELS})
        grade = {g["id"]: g for g in v["answer"]["grades"]}
        for i, key, row, by in cands:
            g = grade.get(i, {"verdict": "ungraded", "better": "", "reason": ""})
            if g["verdict"] in ("correct", "wrong_status"):
                good_total += 1
            for m in by:
                stats[m][g["verdict"]] += 1
                kinds[m][(key[0], g["verdict"])] += 1
            if g["verdict"] != "correct":
                who = "+".join(sorted(by))
                what = f"{row['person']} {row['status']}" if key[0] == "casting" else row["code"]
                examples.append(f"- {q} [{who}] {key[0]} **{what}** -> {g['verdict']}"
                                f"{' (' + g['better'] + ')' if g['better'] else ''}: {g['reason']}")
        for mrow in v["answer"]["missed"]:
            missed_total[mrow["kind"]] += 1
            examples.append(f"- {q} [missed] {mrow['kind']} **{mrow['what']} {mrow['status_or_code']}**: \"{mrow['quote'][:140]}\"")
    universe = good_total + sum(missed_total.values())
    say(f"Films judged: {judged}. Opus batch cost: ${cost:.2f} ({tin:,} in, {tout:,} out).\n")
    say("| Model | Rows | Correct | Right person, wrong status | Wrong | Precision (strict) | Precision (person right) | Recall |")
    say("|---|---|---|---|---|---|---|---|")
    for m in MODELS:
        s = stats[m]
        n = sum(s.values())
        say(f"| {m} | {n} | {s['correct']} | {s['wrong_status']} | {s['wrong']} | "
            f"{s['correct'] / max(1, n):.0%} | {(s['correct'] + s['wrong_status']) / max(1, n):.0%} | "
            f"{(s['correct'] + s['wrong_status']) / max(1, universe):.0%} |")
    say(f"\nRows Opus judged true (correct or right person): {good_total}; rows both models missed: "
        f"{sum(missed_total.values())} ({dict(missed_total)}). Recall is against their sum, {universe}.\n")
    say("| Model | Casting correct / status / wrong | Events correct / wrong |")
    say("|---|---|---|")
    for m in MODELS:
        k = kinds[m]
        say(f"| {m} | {k[('casting', 'correct')]} / {k[('casting', 'wrong_status')]} / {k[('casting', 'wrong')]} | "
            f"{k[('event', 'correct')]} / {k[('event', 'wrong')]} |")
    say("\n## Rows not graded correct, and rows missed\n")
    lines.extend(examples)
    out = os.path.join(pilot.WORKDIR, f"report-{JUDGE_NAME}.md")
    with open(out, "w", encoding="utf-8") as fh:
        fh.write("# Production facts pilot, judge pass (Opus 5.5)\n\n" + "\n".join(lines) + "\n")
    print(f"report written to {out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["select", "extract", "judge", "report"])
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"),
                    help="file holding ANTHROPIC_API_KEY when the environment does not")
    args = ap.parse_args()
    {"select": select, "report": report}.get(args.command, lambda: None)()
    if args.command == "extract":
        extract(args.env)
    elif args.command == "judge":
        judge(args.env)
