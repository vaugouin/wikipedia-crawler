"""Influence (WIKIPEDIA-CRAWLER-034) and versions (WIKIPEDIA-CRAWLER-035), full run on the English movie pages.

Claude Haiku 5.5 with the prompts of work_facts_pilot.py, measured on 2026-12-01 against an Opus 5.5
judge (influence 95 % precision and recall, 74 % of the named works resolved by a link of the page;
versions 92 % precision, recall raised by the prompt rules added after the judge). This script only
collects the answers; loading them needs the tables of the two tickets (DDL by route 2), written once
the answers are in.

    # the text, exported through the gate (doc/sql/export-work-facts-text-en-movie.sql)
    uv run --no-project python work_facts_run.py parse dumpdata/work-run/export.txt
    uv run --no-project --with anthropic python work_facts_run.py submit
    uv run --no-project --with anthropic python work_facts_run.py fetch
    uv run --no-project python work_facts_run.py summary

Work files go to dumpdata/work-run/ (git-ignored).
"""

import argparse
import json
import os
import time
from collections import Counter

import production_facts_pilot as pp
import work_facts_pilot as wp

WORKDIR = os.path.join("dumpdata", "work-run")
BATCHES = os.path.join(WORKDIR, "batches.json")
PER_BATCH = 5000


def parse(path):
    wp.WORKDIR = WORKDIR
    wp.FILMS = os.path.join(WORKDIR, "films.jsonl")
    wp.LINKS = os.path.join(WORKDIR, "links.jsonl")
    wp.parse(path)


def films():
    return wp.load(os.path.join(WORKDIR, "films.jsonl"))


def submit(envfile):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    todo = films()
    done = json.load(open(BATCHES)) if os.path.exists(BATCHES) else []
    start = sum(b["count"] for b in done)
    c = pp.client(envfile)
    systems = {fam: [{"type": "text", "text": s, "cache_control": {"type": "ephemeral"}}] for fam, s in wp.SYSTEMS.items()}
    for i in range(start, len(todo), PER_BATCH):
        chunk = todo[i:i + PER_BATCH]
        requests = [Request(custom_id=wp.key(f), params=MessageCreateParamsNonStreaming(
            model=wp.HAIKU["id"], max_tokens=wp.HAIKU["max_tokens"], system=systems[f["fam"]],
            output_config={"effort": wp.HAIKU["effort"], "format": {"type": "json_schema", "schema": wp.SCHEMAS[f["fam"]]}},
            messages=[{"role": "user", "content": pp.film_text(f)}])) for f in chunk]
        batch = c.messages.batches.create(requests=requests)
        done.append({"id": batch.id, "first": i, "count": len(requests)})
        with open(BATCHES, "w") as fh:
            json.dump(done, fh, indent=1)
        print(f"batch {batch.id}: films {i} to {i + len(requests) - 1}", flush=True)


def fetch(envfile):
    c = pp.client(envfile)
    for b in json.load(open(BATCHES)):
        out_path = os.path.join(WORKDIR, f"answers-{b['id']}.jsonl")
        if os.path.exists(out_path):
            continue
        while c.messages.batches.retrieve(b["id"]).processing_status != "ended":
            time.sleep(60)
        n = Counter()
        with open(out_path, "w", encoding="utf-8") as out:
            for result in c.messages.batches.results(b["id"]):
                n[result.result.type] += 1
                rec = {"qid": result.custom_id, "status": result.result.type, "model": wp.HAIKU["id"]}
                if result.result.type == "succeeded":
                    msg = result.result.message
                    u = msg.usage
                    rec.update(stop_reason=msg.stop_reason, input_tokens=u.input_tokens, output_tokens=u.output_tokens,
                               cache_read=getattr(u, "cache_read_input_tokens", 0) or 0,
                               cache_write=getattr(u, "cache_creation_input_tokens", 0) or 0)
                    text = next((x.text for x in msg.content if x.type == "text"), "")
                    try:
                        rec["answer"] = json.loads(text)
                    except ValueError:
                        rec["raw"] = text
                out.write(json.dumps(rec, ensure_ascii=False) + "\n")
        print(f"{b['id']}: {dict(n)}", flush=True)


def summary():
    by_key = {wp.key(f): f for f in films()}
    stat, rows, tok = Counter(), Counter(), Counter()
    for b in json.load(open(BATCHES)):
        path = os.path.join(WORKDIR, f"answers-{b['id']}.jsonl")
        if not os.path.exists(path):
            stat["batch not fetched"] += 1
            continue
        for r in map(json.loads, open(path, encoding="utf-8")):
            stat[r.get("stop_reason") or r["status"]] += 1
            for k in ("input_tokens", "output_tokens", "cache_read", "cache_write"):
                tok[k] += r.get(k, 0)
            f = by_key.get(r["qid"])
            if f and "answer" in r:
                kept, _ = wp.checked(f, r["answer"])
                for x in kept:
                    rows[(f["fam"], x["relation"] if f["fam"] == "I" else x["type"])] += 1
    pin, pout = wp.HAIKU["price"]
    cost = (tok["input_tokens"] * pin + tok["cache_write"] * pin * 1.25 + tok["cache_read"] * pin * 0.1
            + tok["output_tokens"] * pout) / 1e6 / 2
    print(f"films: {len(by_key)}; {dict(stat)}; tokens {dict(tok)}; batch cost about ${cost:.2f}")
    print(f"rows: {dict(sorted(rows.items()))}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["parse", "submit", "fetch", "summary"])
    ap.add_argument("arg", nargs="?")
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"))
    args = ap.parse_args()
    {"parse": lambda: parse(args.arg), "submit": lambda: submit(args.env),
     "fetch": lambda: fetch(args.env), "summary": summary}[args.command]()
