"""Songs named in the music sections of movie and series pages (WIKIPEDIA-CRAWLER-036 step 2), full run.

The pilot (songs_pilot.py, 2026-12-02, 300 pages, Opus 5.5 judge on 80) measured Haiku 5.5 at 97 %
precision on the song for English movies, 97 % for French movies and 100 % for English series, recall
99 to 100 %, about $0.34 per 1,000 pages. This script runs the same prompt on every page with a music
section: English movie (M) and series (S) pages, then the French movie (F) and series (T) pages whose
English page has no music section (English holds the songs of a work, French only adds works).

    # the text, exported through the gate (doc/sql/export-songs-text-en.sql, export-songs-text-fr.sql)
    uv run --no-project python songs_run.py parse dumpdata/songs-run/export-en.txt dumpdata/songs-run/export-fr.txt
    uv run --no-project --with anthropic python songs_run.py submit
    uv run --no-project --with anthropic python songs_run.py fetch
    uv run --no-project python songs_run.py summary
    uv run --no-project python songs_run.py sql          # doc/sql/load-songs.sql, run by Philippe (route 2)

The rows go to T_WC_T2S_WIKIPEDIA_SONG (doc/sql/migration-wikipedia-llm-read.sql), one per song title
of a work, with the title and performer as the page writes them; the hash of the text read goes to
T_WC_T2S_WIKIPEDIA_LLM_READ (task 'songs'), from which wikipedia_llm_auto.py reads again, each month,
only the pages whose text changed. Matching a row to a song item of Wikidata (SONG_ID_WIKIDATA), and
from there to T_WC_T2S_MOVIE_SONG / T_WC_T2S_SERIE_SONG, is done by tmdb-movie-preprocess.

Work files go to dumpdata/songs-run/ (git-ignored).
"""

import argparse
import hashlib
import json
import os
import time
from collections import Counter

import production_facts_pilot as pp
import songs_pilot as sp

WORKDIR = os.path.join("dumpdata", "songs-run")
FILMS = os.path.join(WORKDIR, "films.jsonl")
BATCHES = os.path.join(WORKDIR, "batches.json")
PER_BATCH = 5000
PROMPT_VERSION = {"en": "2026-12-02", "fr": "2026-12-02-fr"}


def parse(paths):
    """Each export file to works; families M, S, F, T as in songs_pilot.py."""
    os.makedirs(WORKDIR, exist_ok=True)
    seen = set()
    with open(FILMS, "w", encoding="utf-8") as out:
        for path in paths:
            tmp = os.path.join(WORKDIR, "parse-tmp.jsonl")
            sp.parse(path, tmp)
            for line in open(tmp, encoding="utf-8"):
                f = json.loads(line)
                if sp.key(f) not in seen:
                    seen.add(sp.key(f))
                    out.write(line)
            os.remove(tmp)
    print(f"{len(seen)} works written to {FILMS}: {dict(Counter(k[0] for k in seen))}")


def films():
    return sp.load(FILMS)


def submit(envfile):
    todo = films()
    done = json.load(open(BATCHES)) if os.path.exists(BATCHES) else []
    start = sum(b["count"] for b in done)
    c = pp.client(envfile)
    for i in range(start, len(todo), PER_BATCH):
        chunk = todo[i:i + PER_BATCH]
        batch = c.messages.batches.create(requests=[sp.request(f) for f in chunk])
        done.append({"id": batch.id, "first": i, "count": len(chunk)})
        with open(BATCHES, "w") as fh:
            json.dump(done, fh, indent=1)
        print(f"batch {batch.id}: works {i} to {i + len(chunk) - 1}", flush=True)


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
                rec = {"qid": result.custom_id, "status": result.result.type, "model": sp.HAIKU["id"]}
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


def answers():
    out = {}
    for b in json.load(open(BATCHES)):
        path = os.path.join(WORKDIR, f"answers-{b['id']}.jsonl")
        if os.path.exists(path):
            for r in map(json.loads, open(path, encoding="utf-8")):
                out[r["qid"]] = r
    return out


def summary():
    by_key = {sp.key(f): f for f in films()}
    stat, usage, tok, works = Counter(), Counter(), Counter(), Counter()
    for k, r in answers().items():
        stat[r.get("stop_reason") or r["status"]] += 1
        for t in ("input_tokens", "output_tokens", "cache_read", "cache_write"):
            tok[t] += r.get(t, 0)
        f = by_key.get(k)
        if f and "answer" in r:
            kept, _ = sp.checked(f, r["answer"])
            works[(f["fam"], bool(kept))] += 1
            for x in kept:
                usage[x["usage"]] += 1
    pin, pout = sp.HAIKU["price"]
    cost = (tok["input_tokens"] * pin + tok["cache_write"] * pin * 1.25 + tok["cache_read"] * pin * 0.1
            + tok["output_tokens"] * pout) / 1e6 / 2
    print(f"works: {len(by_key)}; {dict(stat)}; tokens {dict(tok)}; batch cost about ${cost:.2f}")
    print(f"works with / without a song: {dict(sorted(works.items()))}; songs by usage: {dict(usage)}")


def q(value):
    if value is None:
        return "NULL"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


# Run after every load, by the .sql of sql() and by wikipedia_llm_auto.py: the T2S ids of the work.
FINISH_SQL = """-- T2S ids of the work (every ID_WIKIDATA column is utf8mb4_unicode_ci: no COLLATE on the join).
UPDATE T_WC_T2S_WIKIPEDIA_SONG w JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = w.ID_WIKIDATA
  SET w.ID_MOVIE = m.ID_MOVIE WHERE w.ID_MOVIE IS NULL AND w.ITEM_TYPE = 'movie';
UPDATE T_WC_T2S_WIKIPEDIA_SONG w JOIN T_WC_T2S_SERIE s ON s.ID_WIKIDATA = w.ID_WIKIDATA
  SET w.ID_SERIE = s.ID_SERIE WHERE w.ID_SERIE IS NULL AND w.ITEM_TYPE = 'serie';
"""

REPORT_SQL = """SELECT ITEM_TYPE, LANG, COUNT(*) AS SONGS, COUNT(DISTINCT ID_WIKIDATA) AS WORKS, SUM(PERFORMER IS NOT NULL) AS WITH_PERFORMER,
       SUM(ID_MOVIE IS NOT NULL OR ID_SERIE IS NOT NULL) AS WITH_T2S_ID FROM T_WC_T2S_WIKIPEDIA_SONG GROUP BY ITEM_TYPE, LANG;
SELECT USAGE_CODE, COUNT(*) AS SONGS FROM T_WC_T2S_WIKIPEDIA_SONG GROUP BY USAGE_CODE ORDER BY SONGS DESC;
SELECT TASK, LANG, COUNT(*) AS PAGES_READ, SUM(ROW_COUNT) AS ROWS_KEPT FROM T_WC_T2S_WIKIPEDIA_LLM_READ GROUP BY TASK, LANG;
"""


def sql(out_path):
    """The load of the answers: English rows first (a French row never replaces an English one)."""
    by_key = {sp.key(f): f for f in films()}
    songs, reads, n_drop = {"en": [], "fr": []}, [], 0
    for k, r in sorted(answers().items()):
        f = by_key.get(k)
        if not f or "answer" not in r:
            continue
        lang = sp.FAMILY_LANG[f["fam"]]
        kept, d = sp.checked(f, r["answer"])
        n_drop += d
        h = hashlib.sha256(pp.film_text(f).encode("utf-8")).hexdigest()
        reads.append(f"('songs', {q(f['qid'])}, {q(lang)}, {q(h)}, {q(sp.HAIKU['id'])}, {q(PROMPT_VERSION[lang])}, NOW(), "
                     f"{len(kept)}, 0, CURDATE(), NOW())")
        for x in kept:
            year = x["year"] if isinstance(x["year"], int) and 1880 <= x["year"] <= 2100 else None
            songs[lang].append(f"({q(f['qid'])}, {q(sp.FAMILY_KIND[f['fam']])}, {q(x['title'].strip()[:300])}, "
                               f"{q(x['performer'].strip()[:300] or None)}, {q(year)}, {q(x['usage'])}, {q(x['quote'])}, {q(lang)}, 0, CURDATE(), NOW())")
    cols = "(ID_WIKIDATA, ITEM_TYPE, SONG_TITLE, PERFORMER, SONG_YEAR, USAGE_CODE, EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED)"
    with open(out_path, "w", encoding="utf-8", newline="\n") as out:
        out.write(f"""-- Songs named in the music sections: load of the run of {sp.HAIKU['id']} over {len(reads)} pages.
-- Generated by songs_run.py sql; needs the tables of migration-wikipedia-llm-read.sql. Replaces the rows
-- of the pages read: T_WC_T2S_WIKIPEDIA_SONG ({len(songs['en'])} English rows, {len(songs['fr'])} French rows,
-- a French row only for a title the English page does not give) and their T_WC_T2S_WIKIPEDIA_LLM_READ rows
-- (task 'songs', hash of the text read), then fills the T2S ids. To be run by Philippe (writes T2S tables).

SET NAMES utf8mb4;

DELETE FROM T_WC_T2S_WIKIPEDIA_SONG;
DELETE FROM T_WC_T2S_WIKIPEDIA_LLM_READ WHERE TASK = 'songs';

""")
        for lang in ("en", "fr"):
            for i in range(0, len(songs[lang]), 500):
                out.write(f"INSERT IGNORE INTO T_WC_T2S_WIKIPEDIA_SONG {cols} VALUES\n" + ",\n".join(songs[lang][i:i + 500]) + ";\n")
        for i in range(0, len(reads), 500):
            out.write("INSERT INTO T_WC_T2S_WIKIPEDIA_LLM_READ (TASK, ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_READ, "
                      "ROW_COUNT, DELETED, DAT_CREAT, TIM_UPDATED) VALUES\n" + ",\n".join(reads[i:i + 500]) + ";\n")
        out.write("\n" + FINISH_SQL + "\n" + REPORT_SQL)
    print(f"{out_path}: {len(reads)} pages, {len(songs['en'])} + {len(songs['fr'])} song rows, {n_drop} dropped by the quote check")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["parse", "submit", "fetch", "summary", "sql"])
    ap.add_argument("paths", nargs="*")
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"))
    args = ap.parse_args()
    {"parse": lambda: parse(args.paths), "submit": lambda: submit(args.env), "fetch": lambda: fetch(args.env),
     "summary": summary, "sql": lambda: sql(args.paths[0] if args.paths else os.path.join("doc", "sql", "load-songs.sql"))}[args.command]()
