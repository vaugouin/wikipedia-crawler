"""Reception labels from the French pages: pilot and judge, before the full French pass.

300 French movie pages, three groups of 100: films the English pass never read (no English page,
or no reception section in English), films English read without finding a label, and films English
labeled (to see what French adds to them, and where the two disagree). Claude Haiku 5.5 reads them
with the French prompt (reception_labels_pilot.SYSTEM_FR); then Claude Opus 5.5 grades the labels of
50 of them (17 per group) against the French text and the same rules, and lists what Haiku missed.
The report also applies the merge rules of reception_labels.py (English first, French only adds,
one verdict per film) to count what the French pass would really add.

    uv run --no-project --with anthropic python reception_labels.py parse dumpdata/reception-labels-fr/extract-fr.txt --lang fr
    uv run --no-project --with anthropic python reception_fr_pilot.py run       # select, Haiku, Opus judge
    uv run --no-project python reception_fr_pilot.py report

Work files go to dumpdata/reception-labels-fr/ (git-ignored).
"""

import argparse
import json
import os
import zlib
from collections import Counter

import reception_labels as rl
import reception_labels_pilot as pilot

rl.set_lang("fr")
WORKDIR = rl.WORKDIR
EN_DIR = os.path.join("dumpdata", "reception-labels")
SELECTED = os.path.join(WORKDIR, "pilot-films.json")
JUDGE = {"id": "claude-opus-5-5", "effort": "high", "max_tokens": 16000, "price": (4.00, 20.00)}
PER_GROUP, JUDGED_PER_GROUP = 100, 17

JUDGE_SYSTEM = """You check labels extracted from the reception of a film in its French Wikipedia article. You receive the text (in French), the rules the extractor followed, and a numbered list of labels, each with the clause the extractor quoted.

Grade every label against the text and the rules:
- correct: the text states it, under the rules.
- wrong: the text does not state it, or the rules exclude it (a figure, one critic's opinion, an age rating, another film...).
Judge only from the text, never from what you know about the film. Keep "reason" to a few words.

Then list in "missed" the labels the rules call for that the list does not have, with the clause that states each one, copied word for word.

The extractor's rules follow.

"""

JUDGE_SCHEMA = {
    "type": "object",
    "properties": {
        "grades": {"type": "array", "items": {
            "type": "object",
            "properties": {"id": {"type": "integer"}, "verdict": {"type": "string", "enum": ["correct", "wrong"]},
                           "reason": {"type": "string"}},
            "required": ["id", "verdict", "reason"], "additionalProperties": False}},
        "missed": {"type": "array", "items": {
            "type": "object",
            "properties": {"code": {"type": "string", "enum": pilot.LABELS}, "quote": {"type": "string"}},
            "required": ["code", "quote"], "additionalProperties": False}},
    },
    "required": ["grades", "missed"],
    "additionalProperties": False,
}


def load_jsonl(path):
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def english():
    """English labels per film (after the quote check), and the set of films English read."""
    films = {f["qid"]: f for f in load_jsonl(os.path.join(EN_DIR, "films.jsonl"))}
    labels = {}
    for path in sorted(os.listdir(EN_DIR)):
        if path.startswith("answers-") and path.endswith(".jsonl"):
            for rec in load_jsonl(os.path.join(EN_DIR, path)):
                if "answer" in rec and rec["qid"] in films:
                    labels[rec["qid"]] = set(rl.checked(films[rec["qid"]]["text"], rec["answer"])[0])
    return labels


def select(fr_films, en_labels):
    groups = {"not read in English": [], "English, no label": [], "English, labeled": []}
    for f in fr_films:
        q = f["qid"]
        key = "not read in English" if q not in en_labels else "English, labeled" if en_labels[q] else "English, no label"
        groups[key].append(q)
    chosen = {}
    for key, qids in groups.items():
        qids.sort(key=lambda q: zlib.crc32(q.encode()))
        chosen[key] = qids[:PER_GROUP]
        print(f"{key}: {len(qids)} films, {len(chosen[key])} chosen")
    with open(SELECTED, "w") as fh:
        json.dump(chosen, fh, indent=1)
    return chosen


def run_batch(c, requests, name):
    batch = c.messages.batches.create(requests=requests)
    print(f"{name}: batch {batch.id}, {len(requests)} requests", flush=True)
    with open(os.path.join(WORKDIR, f"pilot-answers-{name}.jsonl"), "w", encoding="utf-8") as out:
        for rec in rl.batch_results(c, batch.id):
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")


def run(envfile):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    fr = {f["qid"]: f for f in rl.load_films()}
    chosen = select(list(fr.values()), english())
    c = pilot.client(envfile)
    qids = [q for g in chosen.values() for q in g]
    run_batch(c, [Request(custom_id=q, params=MessageCreateParamsNonStreaming(
        model=rl.MODEL["id"], max_tokens=rl.MODEL["max_tokens"], system=rl.SYSTEM,
        output_config={"effort": rl.MODEL["effort"], "format": {"type": "json_schema", "schema": pilot.SCHEMA}},
        messages=[{"role": "user", "content": fr[q]["text"]}])) for q in qids], "haiku")
    answers = {r["qid"]: r for r in load_jsonl(os.path.join(WORKDIR, "pilot-answers-haiku.jsonl")) if "answer" in r}
    judged = [q for g in chosen.values() for q in g[:JUDGED_PER_GROUP] if q in answers]
    requests = []
    for q in judged:
        kept = rl.checked(fr[q]["text"], answers[q]["answer"])[0]
        listing = "\n".join(f"{i + 1}. {code} | detail: {lab['detail'] or '-'} | quote: \"{lab['quote']}\""
                            for i, (code, lab) in enumerate(sorted(kept.items()))) or "(no label)"
        requests.append(Request(custom_id=q, params=MessageCreateParamsNonStreaming(
            model=JUDGE["id"], max_tokens=JUDGE["max_tokens"], system=JUDGE_SYSTEM + rl.SYSTEM,
            output_config={"effort": JUDGE["effort"], "format": {"type": "json_schema", "schema": JUDGE_SCHEMA}},
            messages=[{"role": "user", "content": f"# Text\n\n{fr[q]['text']}\n\n# Labels\n\n{listing}"}])))
    run_batch(c, requests, "judge")


def report():
    fr = {f["qid"]: f for f in rl.load_films()}
    en = english()
    with open(SELECTED) as fh:
        chosen = json.load(fh)
    answers = {r["qid"]: r for r in load_jsonl(os.path.join(WORKDIR, "pilot-answers-haiku.jsonl"))}
    judge = {r["qid"]: r for r in load_jsonl(os.path.join(WORKDIR, "pilot-answers-judge.jsonl"))}
    lines = []
    say = lines.append
    tin = sum(r.get("input_tokens", 0) for r in answers.values())
    tout = sum(r.get("output_tokens", 0) for r in answers.values())
    say(f"Haiku: {len(answers)} films, ${rl.cost(tin, tout):.3f} (${rl.cost(tin, tout) / max(1, len(answers)) * 1000:.2f} per 1,000 films); "
        f"full French pass of {len(fr)} films: about ${rl.cost(tin, tout) / max(1, len(answers)) * len(fr):.2f}.")
    jin = sum(r.get("input_tokens", 0) for r in judge.values())
    jout = sum(r.get("output_tokens", 0) for r in judge.values())
    say(f"Opus judge: {len(judge)} films, ${(jin * JUDGE['price'][0] + jout * JUDGE['price'][1]) / 1e6 / 2:.2f}.\n")
    say("| Group | Films | With a label | Labels kept | Added after the merge rules |")
    say("|---|---|---|---|---|")
    added_by_code = Counter()
    for group, qids in chosen.items():
        n_lab = n_kept = n_added = 0
        for q in qids:
            if "answer" not in answers.get(q, {}):
                continue
            kept = rl.checked(fr[q]["text"], answers[q]["answer"])[0]
            n_kept += len(kept)
            n_lab += bool(kept)
            have = en.get(q, set())
            verdict_en = any(c in rl.SCALE for c in have)
            for code in kept:
                if code in have or (code in rl.SCALE and verdict_en):
                    continue
                n_added += 1
                added_by_code[code] += 1
        say(f"| {group} | {len(qids)} | {n_lab} | {n_kept} | {n_added} |")
    say(f"\nLabels French would add, by code: {dict(added_by_code.most_common())}\n")
    ok = wrong = missed = 0
    examples = []
    for q, r in judge.items():
        if "answer" not in r:
            continue
        kept = sorted(rl.checked(fr[q]["text"], answers[q]["answer"])[0].items())
        for g in r["answer"]["grades"]:
            if g["verdict"] == "correct":
                ok += 1
            else:
                wrong += 1
                if 0 < g["id"] <= len(kept):
                    code, lab = kept[g["id"] - 1]
                    examples.append(f"- {q} wrong **{code}**: {g['reason']} (\"{lab['quote'][:120]}\")")
        for m in r["answer"]["missed"]:
            missed += 1
            examples.append(f"- {q} missed **{m['code']}**: \"{m['quote'][:120]}\"")
    say(f"Judge: {ok} correct, {wrong} wrong (precision {ok / max(1, ok + wrong):.0%}), {missed} missed "
        f"(recall {ok / max(1, ok + missed):.0%}).\n")
    say("## Wrong and missed\n")
    lines.extend(examples)
    say("\n## English and French on the films English labeled (first 25 that differ)\n")
    shown = 0
    for q in chosen["English, labeled"]:
        if "answer" not in answers.get(q, {}):
            continue
        frl = set(rl.checked(fr[q]["text"], answers[q]["answer"])[0])
        if frl != en.get(q, set()) and shown < 25:
            shown += 1
            say(f"- {q}: English {sorted(en[q])}, French {sorted(frl)}")
    out = os.path.join(WORKDIR, "pilot-report.md")
    with open(out, "w", encoding="utf-8") as fh:
        fh.write("# Reception labels from the French pages: pilot\n\n" + "\n".join(lines) + "\n")
    print(f"report written to {out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["run", "report"])
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"))
    args = ap.parse_args()
    run(args.env) if args.command == "run" else report()
