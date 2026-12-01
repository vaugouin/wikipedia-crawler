"""Production facts, French pass: an Opus 5.5 judge on a sample of the run (WIKIPEDIA-CRAWLER-032, -033).

The English run was chosen on a judged pilot (Haiku 5.5 prompt v3: 96 % precision, 89 % recall).
The French pass reuses that prompt in a French variant, run straight on the 10,352 French pages the
English pass did not read (production_facts_run.py --lang fr), so this judge measures it afterwards:
24 films drawn at random with a fixed seed, 18 among the films that gave rows (precision) and 6 among
those that gave none (recall on empty answers). Effort medium and 24 films keep the pass at about
$0.35, what the promotional credit had left on 2026-12-01.

    uv run --no-project --with anthropic python production_facts_judge_fr.py judge
    uv run --no-project python production_facts_judge_fr.py report

Writes dumpdata/production-run-fr/answers-judge-fr.jsonl and report-judge-fr.md (git-ignored).
"""

import argparse
import glob
import json
import os
import random
from collections import Counter

import production_facts_pilot as pilot
import production_facts_judge as jd
import production_facts_run as run

run.set_lang("fr")
WORKDIR = run.WORKDIR
JUDGE = dict(jd.JUDGE, effort="medium")
SYSTEM = jd.JUDGE_SYSTEM.replace("in its English Wikipedia article", "in its French Wikipedia article") + run.SYSTEM
VERDICTS = os.path.join(WORKDIR, "answers-judge-fr.jsonl")


def answers():
    out = {}
    for path in glob.glob(os.path.join(WORKDIR, "answers-msgbatch_*.jsonl")):
        for r in map(json.loads, open(path, encoding="utf-8")):
            if "answer" in r:
                out[r["qid"]] = r
    return out


def selected(films, ans):
    rng = random.Random(20261201)
    with_rows, without = [], []
    for q in sorted(ans):
        c, e, _ = pilot.checked(films[q], ans[q]["answer"])
        (with_rows if c or e else without).append(q)
    return rng.sample(with_rows, 18) + rng.sample(without, 6)


def cands_of(film, answer):
    rows = jd.rows_of(film, answer)
    return [(i + 1, key, row) for i, (key, row) in enumerate(sorted(rows.items(), key=lambda kv: kv[0]))]


def judge(envfile):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    films, ans = {f["qid"]: f for f in run.load_films()}, answers()
    requests = []
    system = [{"type": "text", "text": SYSTEM, "cache_control": {"type": "ephemeral"}}]
    for q in selected(films, ans):
        cands = [(i, k, r, {"haiku"}) for i, k, r in cands_of(films[q], ans[q]["answer"])]
        user = f"# Text\n\n{pilot.film_text(films[q])}\n\n# Candidate rows\n\n{jd.candidate_text(cands)}"
        params = dict(model=JUDGE["id"], max_tokens=JUDGE["max_tokens"], system=system,
                      output_config={"effort": JUDGE["effort"], "format": {"type": "json_schema", "schema": jd.JUDGE_SCHEMA}},
                      messages=[{"role": "user", "content": user}])
        requests.append(Request(custom_id=q, params=MessageCreateParamsNonStreaming(**params)))
    jd.pilot.WORKDIR = WORKDIR
    jd.run_batch(requests, envfile, "judge-fr")


def report():
    films, ans = {f["qid"]: f for f in run.load_films()}, answers()
    verdicts = {r["qid"]: r for r in map(json.loads, open(VERDICTS, encoding="utf-8"))}
    tin = sum(r.get("input_tokens", 0) for r in verdicts.values())
    tout = sum(r.get("output_tokens", 0) for r in verdicts.values())
    cost = (tin * JUDGE["price"][0] + tout * JUDGE["price"][1]) / 1e6 / 2
    stat, kinds, missed, lines = Counter(), Counter(), Counter(), []
    for q in selected(films, ans):
        v = verdicts.get(q, {})
        if "answer" not in v:
            continue
        stat["films"] += 1
        grade = {g["id"]: g for g in v["answer"]["grades"]}
        for i, key, row in cands_of(films[q], ans[q]["answer"]):
            g = grade.get(i, {"verdict": "ungraded", "better": "", "reason": ""})
            stat[g["verdict"]] += 1
            kinds[(key[0], g["verdict"])] += 1
            if g["verdict"] != "correct":
                what = f"{row['person']} {row['status']}" if key[0] == "casting" else row["code"]
                lines.append(f"- {q} {key[0]} **{what}** -> {g['verdict']}"
                             f"{' (' + g['better'] + ')' if g['better'] else ''}: {g['reason']}")
        for m in v["answer"]["missed"]:
            missed[m["kind"]] += 1
            lines.append(f"- {q} [missed] {m['kind']} **{m['what']} {m['status_or_code']}**: \"{m['quote'][:140]}\"")
    rows = stat["correct"] + stat["wrong_status"] + stat["wrong"] + stat["ungraded"]
    good = stat["correct"] + stat["wrong_status"]
    universe = good + sum(missed.values())
    head = [f"Films judged: {stat['films']}. Opus batch cost: ${cost:.2f} ({tin:,} in, {tout:,} out).", "",
            f"Rows: {rows}; correct {stat['correct']}, right person wrong status {stat['wrong_status']}, wrong {stat['wrong']}.",
            f"Precision strict {stat['correct'] / max(1, rows):.0%}, person right {good / max(1, rows):.0%}; "
            f"missed {sum(missed.values())} ({dict(missed)}); recall {good / max(1, universe):.0%}.",
            f"Casting correct / status / wrong: {kinds[('casting', 'correct')]} / {kinds[('casting', 'wrong_status')]} / "
            f"{kinds[('casting', 'wrong')]}; events correct / wrong: {kinds[('event', 'correct')]} / {kinds[('event', 'wrong')]}.",
            "", "## Rows not graded correct, and rows missed", ""]
    out = os.path.join(WORKDIR, "report-judge-fr.md")
    with open(out, "w", encoding="utf-8") as fh:
        fh.write("# Production facts, French pass, judge (Opus 5.5)\n\n" + "\n".join(head + lines) + "\n")
    print("\n".join(head[:5]))
    print(f"report written to {out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["judge", "report"])
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"))
    args = ap.parse_args()
    judge(args.env) if args.command == "judge" else report()
