"""Production facts, full run: casting candidates and production events of the English movie pages,
read by Claude Haiku 5.5 with prompt v3 (WIKIPEDIA-CRAWLER-032, -033).

The pilot (production_facts_pilot.py, production_facts_judge.py) chose Haiku 5.5 with prompt v3:
96 % precision and 89 % recall against an Opus 5.5 judge on 50 films, at about $0.22 per 1,000 films.
This script only collects the answers. Loading them needs the tables of the two tickets (DDL by
route 2) and a load step, written once the tables exist; the answers wait in dumpdata/ meanwhile.

    # the text, exported through the gate in four chunks (doc/sql/export-production-facts-text-en-movie-<k>.sql)
    uv run --no-project python production_facts_run.py parse dumpdata/production-run/export-*.txt
    uv run --no-project --with anthropic python production_facts_run.py submit     # Message Batches API
    uv run --no-project --with anthropic python production_facts_run.py fetch      # waits, saves the answers
    uv run --no-project python production_facts_run.py summary

Work files go to dumpdata/production-run/ (git-ignored).
"""

import argparse
import json
import os
import time
from collections import Counter

import production_facts_pilot as pilot

WORKDIR = os.path.join("dumpdata", "production-run")
FILMS = os.path.join(WORKDIR, "films-en-movie.jsonl")
BATCHES = os.path.join(WORKDIR, "batches.json")
PER_BATCH = 5000    # requests per batch: the API caps a batch at 100,000 requests or 256 MB, and a request weighs up to about 25 KB
MODEL = pilot.MODELS["haiku-v2"]  # Haiku 5.5, adaptive thinking, effort high; the prompt is v3 below
PROMPT_VERSION = "v3"


def parse(paths):
    """Each export file to films; a film split across two files cannot happen (chunks are by Qid)."""
    os.makedirs(WORKDIR, exist_ok=True)
    pilot.C_SAMPLE_MAX = 10 ** 9
    seen = set()
    with open(FILMS, "w", encoding="utf-8") as out:
        for path in paths:
            tmp = os.path.join(WORKDIR, "parse-tmp.jsonl")
            pilot.FILMS, pilot.LINKS = tmp, os.path.join(WORKDIR, "links-tmp.jsonl")
            pilot.parse(path)
            with open(tmp, encoding="utf-8") as fh:
                for line in fh:
                    film = json.loads(line)
                    if film["qid"] in seen:
                        continue
                    seen.add(film["qid"])
                    out.write(line)
            os.remove(tmp)
    print(f"{len(seen)} films written to {FILMS}")


def load_films():
    with open(FILMS, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def submit(envfile):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    films = load_films()
    done = json.load(open(BATCHES)) if os.path.exists(BATCHES) else []
    start = sum(b["count"] for b in done)
    c = pilot.client(envfile)
    # The system prompt is the same for every request: marked for caching, so the requests a batch
    # serves while the cache is warm pay the cache-read price for it.
    system = [{"type": "text", "text": pilot.SYSTEM_V3, "cache_control": {"type": "ephemeral"}}]
    for i in range(start, len(films), PER_BATCH):
        chunk = films[i:i + PER_BATCH]
        requests = []
        for film in chunk:
            params = dict(model=MODEL["id"], max_tokens=MODEL["max_tokens"], system=system,
                          output_config={"effort": MODEL["effort"], "format": {"type": "json_schema", "schema": pilot.SCHEMA_V3}},
                          messages=[{"role": "user", "content": pilot.film_text(film)}])
            requests.append(Request(custom_id=film["qid"], params=MessageCreateParamsNonStreaming(**params)))
        batch = c.messages.batches.create(requests=requests)
        done.append({"id": batch.id, "first": i, "count": len(requests)})
        with open(BATCHES, "w") as fh:
            json.dump(done, fh, indent=1)
        print(f"batch {batch.id}: films {i} to {i + len(requests) - 1}", flush=True)


def fetch(envfile):
    c = pilot.client(envfile)
    for b in json.load(open(BATCHES)):
        out_path = os.path.join(WORKDIR, f"answers-{b['id']}.jsonl")
        if os.path.exists(out_path):
            continue
        while True:
            batch = c.messages.batches.retrieve(b["id"])
            if batch.processing_status == "ended":
                break
            print(f"{b['id']}: {batch.processing_status}, {batch.request_counts.processing} still processing", flush=True)
            time.sleep(60)
        n = Counter()
        with open(out_path, "w", encoding="utf-8") as out:
            for result in c.messages.batches.results(b["id"]):
                n[result.result.type] += 1
                rec = {"qid": result.custom_id, "status": result.result.type, "model": MODEL["id"],
                       "prompt": PROMPT_VERSION}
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
    films = {f["qid"]: f for f in load_films()}
    stat, cast, events = Counter(), Counter(), Counter()
    tok = Counter()
    for b in json.load(open(BATCHES)):
        path = os.path.join(WORKDIR, f"answers-{b['id']}.jsonl")
        if not os.path.exists(path):
            stat["batch not fetched"] += 1
            continue
        for r in map(json.loads, open(path, encoding="utf-8")):
            stat[r.get("stop_reason") or r["status"]] += 1
            for k in ("input_tokens", "output_tokens", "cache_read", "cache_write"):
                tok[k] += r.get(k, 0)
            if "answer" in r:
                c, e, d = pilot.checked(films[r["qid"]], r["answer"])
                stat["rows dropped by the quote check"] += d
                for (_p, s) in c:
                    cast[s] += 1
                for code in e:
                    events[code] += 1
    price_in, price_out = MODEL["price"]
    cost = (tok["input_tokens"] * price_in + tok["cache_write"] * price_in * 1.25
            + tok["cache_read"] * price_in * 0.1 + tok["output_tokens"] * price_out) / 1e6 / 2
    print(f"films: {len(films)}; {dict(stat)}")
    print(f"tokens: {dict(tok)}; batch cost about ${cost:.2f}")
    print(f"casting rows by status: {dict(cast)}")
    print(f"events: {dict(events)}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["parse", "submit", "fetch", "summary"])
    ap.add_argument("paths", nargs="*", help="export result files, for parse")
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"),
                    help="file holding ANTHROPIC_API_KEY when the environment does not")
    args = ap.parse_args()
    if args.command == "parse":
        parse(args.paths)
    elif args.command == "submit":
        submit(args.env)
    elif args.command == "fetch":
        fetch(args.env)
    else:
        summary()
