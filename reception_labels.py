"""Critical reception labels of movies: full run over the English Wikipedia pages.

Claude Haiku 5.5 (thinking on, Message Batches API) reads, for each film, the lead and the
reception, box office, legacy, controversy and censorship sections, and returns the labels the
text states in words, each with the sentence that states it, plus the Rotten Tomatoes, Metacritic
and CinemaScore figures the page quotes. A label is kept only when its quote is in the text.

The prompt, the answer schema and the quote check are those of reception_labels_pilot.py, which
measured them on 543 films (2026-11-28: same labels as Sonnet 5.5 on 90 % of the films with
thinking on, 70 % with thinking off, so thinking stays on). They are imported from there so that
the pilot and the run cannot drift apart.

The script has no database access: the text comes from the result of
doc/sql/extract-reception-labels-text.sql and the labels leave as a .sql file of INSERTs for
the tables of doc/sql/migration-reception-labels.sql.

    uv run --with anthropic python reception_labels.py parse <result of the extraction query>
    uv run --with anthropic python reception_labels.py submit     # one batch per 10,000 films
    uv run --with anthropic python reception_labels.py fetch      # waits, saves the answers, prints the cost
    uv run --with anthropic python reception_labels.py sql        # doc/sql/load-reception-labels.sql

Work files go to dumpdata/reception-labels/ (git-ignored). submit skips the films that already
have an answer or a pending batch, so an interrupted run is resumed by running it again.
"""

import argparse
import base64
import glob
import json
import os
import re
import time
from collections import Counter, defaultdict

import reception_labels_pilot as pilot

WORKDIR = os.path.join("dumpdata", "reception-labels")
FILMS = os.path.join(WORKDIR, "films.jsonl")
BATCH_SIZE = 10000          # the API takes 100,000 requests or 256 MB per batch; a request is about 12 KB
MODEL = pilot.MODELS["haiku-think"]
PROMPT_VERSION = "2026-11-28"
LANG = "en"
SCALE = {code: i + 1 for i, code in enumerate(pilot.CRITICS_SCALE)}
# Asked by the prompt but never found by either model in the pilot: not loaded.
DROPPED_CODES = {"reputation_declined"}


def strip_infobox(text):
    """Drop the infobox list that opens the lead (nearly half of the lead's characters in the
    pilot): cast, crew and figures, from which no label may be derived."""
    return re.sub(r"\AInfobox\n+(?:- .*\n?)+", "", text).strip()


def parse(path):
    """Result of the extraction query to films.jsonl. Rows are `| Qid | piece | hash | base64 |`."""
    row = re.compile(r"^\| (Q\d+) +\| +(\d+) \| ([0-9a-f]{64}|) *\| ([A-Za-z0-9+/=]+) *\|$")
    pieces, hashes = defaultdict(dict), {}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            m = row.match(line.rstrip("\n"))
            if not m:
                continue
            qid, n, h, piece = m.groups()
            pieces[qid][int(n)] = piece
            if h:
                hashes[qid] = h
    os.makedirs(WORKDIR, exist_ok=True)
    chars = 0
    with open(FILMS, "w", encoding="utf-8") as out:
        for qid in sorted(pieces, key=lambda q: int(q[1:])):
            raw = base64.b64decode("".join(p for _, p in sorted(pieces[qid].items()))).decode("utf-8", "replace")
            parts = []
            for sec in re.split(r"(?m)^## ", raw):
                if not sec.strip():
                    continue
                title, _, body = sec.partition("\n")
                body = pilot.clean(body)
                if not parts:                       # the lead comes first (DISPLAY_ORDER = 1)
                    title, body = "Lead", strip_infobox(body)
                if body:
                    parts.append(f"## {title.strip()}\n{body}")
            text = "\n\n".join(parts)
            chars += len(text)
            out.write(json.dumps({"qid": qid, "hash": hashes.get(qid), "text": text}, ensure_ascii=False) + "\n")
    print(f"{len(pieces)} films written to {FILMS}, {chars // max(1, len(pieces))} characters per film, "
          f"{sum(1 for q in pieces if q not in hashes)} without hash")


def load_films():
    with open(FILMS, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def load_answers():
    answers = {}
    for path in sorted(glob.glob(os.path.join(WORKDIR, "answers-*.jsonl"))):
        with open(path, encoding="utf-8") as fh:
            for rec in map(json.loads, fh):
                if "answer" in rec:
                    answers[rec["qid"]] = rec
    return answers


def batch_files():
    return sorted(glob.glob(os.path.join(WORKDIR, "batch-*.json")))


def submit(envfile, limit=None):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    done = set(load_answers())
    for path in batch_files():
        with open(path) as fh:
            meta = json.load(fh)
        if not os.path.exists(os.path.join(WORKDIR, f"answers-{meta['id']}.jsonl")):
            done.update(meta["qids"])           # still pending: do not send twice
    todo = [f for f in load_films() if f["qid"] not in done and f["text"]][:limit]
    c = pilot.client(envfile)
    for i in range(0, len(todo), BATCH_SIZE):
        chunk = todo[i:i + BATCH_SIZE]
        requests = [Request(custom_id=f["qid"], params=MessageCreateParamsNonStreaming(
            model=MODEL["id"], max_tokens=MODEL["max_tokens"], system=pilot.SYSTEM,
            output_config={"effort": MODEL["effort"], "format": {"type": "json_schema", "schema": pilot.SCHEMA}},
            messages=[{"role": "user", "content": f["text"]}])) for f in chunk]
        batch = c.messages.batches.create(requests=requests)
        with open(os.path.join(WORKDIR, f"batch-{batch.id}.json"), "w") as fh:
            json.dump({"id": batch.id, "qids": [f["qid"] for f in chunk]}, fh)
        print(f"batch {batch.id} created, {len(chunk)} films", flush=True)
    print(f"{len(todo)} films submitted, {len(done)} already answered or pending")


def fetch(envfile):
    c = pilot.client(envfile)
    tin = tout = 0
    total = Counter()
    for path in batch_files():
        with open(path) as fh:
            batch_id = json.load(fh)["id"]
        out_path = os.path.join(WORKDIR, f"answers-{batch_id}.jsonl")
        if not os.path.exists(out_path):
            while True:
                batch = c.messages.batches.retrieve(batch_id)
                if batch.processing_status == "ended":
                    break
                print(f"{batch_id}: {batch.request_counts.processing} still processing", flush=True)
                time.sleep(60)
            with open(out_path + ".tmp", "w", encoding="utf-8") as out:
                for result in c.messages.batches.results(batch_id):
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
            os.replace(out_path + ".tmp", out_path)
        with open(out_path, encoding="utf-8") as fh:
            for rec in map(json.loads, fh):
                total["usable" if "answer" in rec else rec.get("stop_reason") or rec["status"]] += 1
                tin += rec.get("input_tokens", 0)
                tout += rec.get("output_tokens", 0)
    cost = (tin * MODEL["price"][0] + tout * MODEL["price"][1]) / 1e6 / 2
    print(f"{dict(total)}; {tin:,} tokens in, {tout:,} out; batch cost ${cost:.2f}")


def q(value):
    """SQL literal. Backslashes are doubled: MariaDB reads them as escapes inside strings."""
    if value is None:
        return "NULL"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


def small(value, top):
    return value if isinstance(value, int) and 0 <= value <= top else None


def sql(out_path):
    films = {f["qid"]: f for f in load_films()}
    answers = load_answers()
    runs, labels, counts, dropped = [], [], Counter(), 0
    for qid, rec in sorted(answers.items(), key=lambda kv: int(kv[0][1:])):
        film, ans = films.get(qid), rec["answer"]
        if not film:
            continue
        text = pilot.norm(film["text"])
        kept, scale = {}, None
        for lab in ans.get("labels", []):
            code = lab["code"]
            if code in DROPPED_CODES or code in kept or not lab["quote"] or pilot.norm(lab["quote"]) not in text \
                    or (code in SCALE and scale is not None):
                dropped += 1
                continue
            if code in SCALE:
                scale = SCALE[code]
            kept[code] = lab
        for code, lab in kept.items():
            counts[code] += 1
            labels.append(f"({q(qid)}, @{code}, {q(lab['detail'][:500] or None)}, {q(lab['quote'])}, {q(LANG)}, 0, CURDATE(), NOW())")
        cs = ans.get("cinemascore")
        runs.append(f"({q(qid)}, {q(LANG)}, {q(film['hash'])}, {q(MODEL['id'])}, {q(PROMPT_VERSION)}, NOW(), {len(kept)}, "
                    f"{q(scale)}, {q(small(ans.get('rotten_tomatoes_pct'), 100))}, {q(small(ans.get('rotten_tomatoes_reviews'), 100000))}, "
                    f"{q(small(ans.get('metacritic_score'), 100))}, {q(cs if cs in pilot.CINEMASCORE else None)}, 0, CURDATE(), NOW())")
    codes = [c for c in pilot.LABELS if c not in DROPPED_CODES]
    with open(out_path, "w", encoding="utf-8", newline="\n") as out:
        out.write(f"""-- Critical reception labels: load of the run of {MODEL['id']} (prompt {PROMPT_VERSION}) over
-- {len(runs)} English movie pages. Generated by reception_labels.py sql; needs the tables of
-- migration-reception-labels.sql. Writes T_WC_T2S_MOVIE_RECEPTION ({len(runs)} rows, one per film
-- read) and T_WC_T2S_MOVIE_RECEPTION_LABEL ({len(labels)} rows), replacing the rows of the same
-- films, then fills ID_MOVIE and the film count of each label. To be run by Philippe.

SET NAMES utf8mb4;
""")
        for code in codes:
            out.write(f"SET @{code} = (SELECT ID_RECEPTION_LABEL FROM T_WC_T2S_RECEPTION_LABEL WHERE LABEL_CODE = '{code}');\n")
        out.write("\nCREATE TEMPORARY TABLE TMP_RECEPTION_QID (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY);\n")
        qids = [r.split(",", 1)[0][1:] for r in runs]
        for i in range(0, len(qids), 2000):
            out.write("INSERT INTO TMP_RECEPTION_QID VALUES " + ", ".join(f"({x})" for x in qids[i:i + 2000]) + ";\n")
        out.write(f"""
DELETE l FROM T_WC_T2S_MOVIE_RECEPTION_LABEL l JOIN TMP_RECEPTION_QID t ON t.ID_WIKIDATA = l.ID_WIKIDATA;
DELETE r FROM T_WC_T2S_MOVIE_RECEPTION r JOIN TMP_RECEPTION_QID t ON t.ID_WIKIDATA = r.ID_WIKIDATA WHERE r.LANG = {q(LANG)};

""")
        for i in range(0, len(runs), 500):
            out.write("INSERT INTO T_WC_T2S_MOVIE_RECEPTION (ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_LABELED, LABEL_COUNT, "
                      "CRITICS_SCALE, ROTTEN_TOMATOES_PCT, ROTTEN_TOMATOES_REVIEWS, METACRITIC_SCORE, CINEMASCORE, DELETED, DAT_CREAT, TIM_UPDATED) VALUES\n"
                      + ",\n".join(runs[i:i + 500]) + ";\n")
        for i in range(0, len(labels), 500):
            out.write("INSERT INTO T_WC_T2S_MOVIE_RECEPTION_LABEL (ID_WIKIDATA, ID_RECEPTION_LABEL, DETAIL, EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED) VALUES\n"
                      + ",\n".join(labels[i:i + 500]) + ";\n")
        out.write("""
UPDATE T_WC_T2S_MOVIE_RECEPTION r JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = r.ID_WIKIDATA SET r.ID_MOVIE = m.ID_MOVIE WHERE r.ID_MOVIE IS NULL;
UPDATE T_WC_T2S_MOVIE_RECEPTION_LABEL l JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = l.ID_WIKIDATA SET l.ID_MOVIE = m.ID_MOVIE WHERE l.ID_MOVIE IS NULL;
UPDATE T_WC_T2S_RECEPTION_LABEL d SET d.MOVIE_COUNT = (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_RECEPTION_LABEL l WHERE l.ID_RECEPTION_LABEL = d.ID_RECEPTION_LABEL AND l.ID_MOVIE IS NOT NULL), d.TIM_UPDATED = NOW();

SELECT COUNT(*) AS FILMS_READ, SUM(ID_MOVIE IS NOT NULL) AS WITH_ID_MOVIE, SUM(LABEL_COUNT > 0) AS WITH_A_LABEL, SUM(CRITICS_SCALE IS NOT NULL) AS WITH_CRITICS_VERDICT,
       SUM(ROTTEN_TOMATOES_PCT IS NOT NULL) AS WITH_ROTTEN_TOMATOES, SUM(METACRITIC_SCORE IS NOT NULL) AS WITH_METACRITIC, SUM(CINEMASCORE IS NOT NULL) AS WITH_CINEMASCORE
FROM T_WC_T2S_MOVIE_RECEPTION;
SELECT d.LABEL_CODE, d.MOVIE_COUNT, COUNT(l.ID_ROW) AS PAGES FROM T_WC_T2S_RECEPTION_LABEL d LEFT JOIN T_WC_T2S_MOVIE_RECEPTION_LABEL l ON l.ID_RECEPTION_LABEL = d.ID_RECEPTION_LABEL GROUP BY d.ID_RECEPTION_LABEL ORDER BY d.DISPLAY_ORDER;
""")
    print(f"{out_path}: {len(runs)} films, {len(labels)} labels kept, {dropped} dropped")
    for code in codes:
        print(f"  {code:20} {counts[code]}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["parse", "submit", "fetch", "sql"])
    ap.add_argument("arg", nargs="?", help="result file for parse, output file for sql")
    ap.add_argument("--limit", type=int, help="submit at most this many films")
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"),
                    help="file holding ANTHROPIC_API_KEY when the environment does not")
    args = ap.parse_args()
    if args.command == "parse":
        parse(args.arg)
    elif args.command == "submit":
        submit(args.env, args.limit)
    elif args.command == "fetch":
        fetch(args.env)
    else:
        sql(args.arg or os.path.join("doc", "sql", "load-reception-labels.sql"))
