"""Influence (WIKIPEDIA-CRAWLER-034) and versions (WIKIPEDIA-CRAWLER-035), full run on the movie pages, English or French.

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

French pass (2026-12-02): --lang fr on every command, text exported by
doc/sql/export-work-facts-text-fr-movie.sql (the French pages the English pass did not read for the
same family), prompts SYSTEMS_FR of work_facts_pilot.py, work files in dumpdata/work-run-fr/, load
doc/sql/load-work-facts-fr.sql (rows with LANG 'fr', replacing only French rows).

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
LANG = "en"
SYSTEMS = wp.SYSTEMS


def set_lang(lang):
    global LANG, WORKDIR, BATCHES, SYSTEMS
    LANG = lang
    if lang == "fr":
        WORKDIR = os.path.join("dumpdata", "work-run-fr")
        BATCHES = os.path.join(WORKDIR, "batches.json")
        SYSTEMS = wp.SYSTEMS_FR


def parse(path):
    wp.WORKDIR = WORKDIR
    wp.FILMS = os.path.join(WORKDIR, "films.jsonl")
    wp.LINKS = os.path.join(WORKDIR, "links.jsonl")
    wp.parse(path)
    if LANG == "fr":
        # The French lead opens with the infobox as a table (cast, crew, figures): no fact of either family.
        from production_facts_run import strip_infobox_fr
        fs = films()
        for f in fs:
            for s in f["sections"]:
                if s["order"] == 1:
                    s["text"] = strip_infobox_fr(s["text"])
        with open(wp.FILMS, "w", encoding="utf-8") as out:
            out.writelines(json.dumps(f, ensure_ascii=False) + "\n" for f in fs)


def films():
    return wp.load(os.path.join(WORKDIR, "films.jsonl"))


def submit(envfile):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    todo = films()
    done = json.load(open(BATCHES)) if os.path.exists(BATCHES) else []
    start = sum(b["count"] for b in done)
    c = pp.client(envfile)
    systems = {fam: [{"type": "text", "text": s, "cache_control": {"type": "ephemeral"}}] for fam, s in SYSTEMS.items()}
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


# Run after every load, by the .sql of sql() and by wikipedia_llm_auto.py: ids, links and counts.
FINISH_SQL = """-- The other work: a link of the same page whose anchor is the title, to a movie or a series we hold.
UPDATE T_WC_T2S_WORK_INFLUENCE w
  JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK k ON k.ID_WIKIDATA = w.ID_WIKIDATA AND k.LANG = w.LANG AND k.ANCHOR = w.TARGET_TITLE
  JOIN T_WC_WIKIDATA_MOVIE m ON m.ID_WIKIDATA = k.TARGET_ID_WIKIDATA
  SET w.TARGET_ID_WIKIDATA = k.TARGET_ID_WIKIDATA WHERE w.TARGET_ID_WIKIDATA IS NULL;
UPDATE T_WC_T2S_WORK_INFLUENCE w
  JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK k ON k.ID_WIKIDATA = w.ID_WIKIDATA AND k.LANG = w.LANG AND k.ANCHOR = w.TARGET_TITLE
  JOIN T_WC_WIKIDATA_SERIE s ON s.ID_WIKIDATA = k.TARGET_ID_WIKIDATA
  SET w.TARGET_ID_WIKIDATA = k.TARGET_ID_WIKIDATA WHERE w.TARGET_ID_WIKIDATA IS NULL;

-- T2S ids (every ID_WIKIDATA column is utf8mb4_unicode_ci since the collation migration of 2026-11-30: no COLLATE on the join (forcing the other collation there stops either index from being used and the load of 2026-12-01 hung for hours on it)).
UPDATE T_WC_T2S_WORK_INFLUENCE w JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = w.ID_WIKIDATA
  SET w.ID_MOVIE = m.ID_MOVIE WHERE w.ID_MOVIE IS NULL;
UPDATE T_WC_T2S_WORK_INFLUENCE w JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = w.TARGET_ID_WIKIDATA
  SET w.TARGET_ID_MOVIE = m.ID_MOVIE WHERE w.TARGET_ID_MOVIE IS NULL;
UPDATE T_WC_T2S_WORK_INFLUENCE w JOIN T_WC_T2S_SERIE s ON s.ID_WIKIDATA = w.TARGET_ID_WIKIDATA
  SET w.TARGET_ID_SERIE = s.ID_SERIE WHERE w.TARGET_ID_SERIE IS NULL;
UPDATE T_WC_T2S_MOVIE_VERSION v JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = v.ID_WIKIDATA
  SET v.ID_MOVIE = m.ID_MOVIE WHERE v.ID_MOVIE IS NULL;

UPDATE T_WC_T2S_INFLUENCE_RELATION r SET r.ROW_COUNT = (SELECT COUNT(*) FROM T_WC_T2S_WORK_INFLUENCE w
  WHERE w.ID_INFLUENCE_RELATION = r.ID_INFLUENCE_RELATION AND w.ID_MOVIE IS NOT NULL), r.TIM_UPDATED = NOW();
UPDATE T_WC_T2S_VERSION_TYPE t SET t.MOVIE_COUNT = (SELECT COUNT(DISTINCT v.ID_MOVIE) FROM T_WC_T2S_MOVIE_VERSION v
  WHERE v.ID_VERSION_TYPE = t.ID_VERSION_TYPE AND v.ID_MOVIE IS NOT NULL), t.TIM_UPDATED = NOW();
"""

REPORT_SQL = """SELECT COUNT(*) AS INFLUENCE_ROWS, SUM(ID_MOVIE IS NOT NULL) AS WITH_ID_MOVIE, SUM(TARGET_ID_WIKIDATA IS NOT NULL) AS TARGET_RESOLVED,
       SUM(TARGET_ID_MOVIE IS NOT NULL) AS TARGET_MOVIE, SUM(TARGET_ID_SERIE IS NOT NULL) AS TARGET_SERIE FROM T_WC_T2S_WORK_INFLUENCE;
SELECT RELATION_CODE, ROW_COUNT FROM T_WC_T2S_INFLUENCE_RELATION ORDER BY DISPLAY_ORDER;
SELECT COUNT(*) AS VERSION_ROWS, SUM(ID_MOVIE IS NOT NULL) AS WITH_ID_MOVIE, SUM(RUNTIME_MINUTES IS NOT NULL) AS WITH_RUNTIME FROM T_WC_T2S_MOVIE_VERSION;
SELECT TYPE_CODE, MOVIE_COUNT FROM T_WC_T2S_VERSION_TYPE ORDER BY DISPLAY_ORDER;
"""


def q(value):
    if value is None:
        return "NULL"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


def sql(out_path):
    """The load of the answers into the tables of doc/sql/migration-work-facts.sql (English pages).

    Replaces the English rows of the films read. The other work of an influence row is resolved by
    a link of the same page whose anchor is its title (to a movie or series we hold), then the T2S ids.
    """
    by_key = {wp.key(f): f for f in films()}
    inf, ver, qids = [], [], {"I": set(), "V": set()}
    for b in json.load(open(BATCHES)):
        path = os.path.join(WORKDIR, f"answers-{b['id']}.jsonl")
        if not os.path.exists(path):
            continue
        for r in map(json.loads, open(path, encoding="utf-8")):
            f = by_key.get(r["qid"])
            if not f or "answer" not in r:
                continue
            qids[f["fam"]].add(f["qid"])
            kept, _ = wp.checked(f, r["answer"])
            seen = set()
            for x in kept:
                if f["fam"] == "I":
                    k = (x["work"].strip().lower(), x["relation"])
                    if k in seen or not x["work"].strip():
                        continue
                    seen.add(k)
                    year = x["year"] if isinstance(x["year"], int) and 1880 <= x["year"] <= 2100 else None
                    inf.append(f"({q(f['qid'])}, @rel_{x['relation']}, {q(x['work'].strip()[:300])}, {q(year)}, {q(x['kind'])}, "
                               f"{q(x['quote'])}, '{LANG}', 0, CURDATE(), NOW())")
                else:
                    rt = x["runtime_minutes"] if isinstance(x["runtime_minutes"], int) and 1 <= x["runtime_minutes"] <= 2000 else None
                    year = x["year"] if isinstance(x["year"], int) and 1880 <= x["year"] <= 2100 else None
                    ver.append(f"({q(f['qid'])}, @vt_{x['type']}, {q(rt)}, {q(year)}, {q(x['detail'][:500] or None)}, "
                               f"{q(x['quote'])}, '{LANG}', 0, CURDATE(), NOW())")
    with open(out_path, "w", encoding="utf-8", newline="\n") as out:
        out.write(f"""-- Influence and versions: load of the run of {wp.HAIKU['id']} over the {'French' if LANG == 'fr' else 'English'} movie pages
-- ({len(qids['I'])} read for influence, {len(qids['V'])} for versions). Generated by work_facts_run.py sql;
-- needs the tables of migration-work-facts.sql. Writes T_WC_T2S_WORK_INFLUENCE ({len(inf)} rows) and
-- T_WC_T2S_MOVIE_VERSION ({len(ver)} rows), replacing the '{LANG}' rows of the same films, then
-- resolves the other works and fills the ids and counts. To be run by Philippe (writes T2S tables).

SET NAMES utf8mb4;

""")
        for code in wp.RELATIONS:
            out.write(f"SET @rel_{code} = (SELECT ID_INFLUENCE_RELATION FROM T_WC_T2S_INFLUENCE_RELATION WHERE RELATION_CODE = '{code}');\n")
        for code in wp.VERSION_TYPES:
            out.write(f"SET @vt_{code} = (SELECT ID_VERSION_TYPE FROM T_WC_T2S_VERSION_TYPE WHERE TYPE_CODE = '{code}');\n")
        for fam, table in (("I", "T_WC_T2S_WORK_INFLUENCE"), ("V", "T_WC_T2S_MOVIE_VERSION")):
            out.write(f"\nCREATE TEMPORARY TABLE TMP_QID_{fam} (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY) "
                      "DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;\n")
            ids = sorted(qids[fam])
            for i in range(0, len(ids), 2000):
                out.write(f"INSERT INTO TMP_QID_{fam} VALUES " + ", ".join(f"('{x}')" for x in ids[i:i + 2000]) + ";\n")
            out.write(f"DELETE x FROM {table} x JOIN TMP_QID_{fam} t ON t.ID_WIKIDATA = x.ID_WIKIDATA WHERE x.LANG = '{LANG}';\n")
        for i in range(0, len(inf), 500):
            out.write("INSERT IGNORE INTO T_WC_T2S_WORK_INFLUENCE (ID_WIKIDATA, ID_INFLUENCE_RELATION, TARGET_TITLE, TARGET_YEAR, TARGET_KIND, "
                      "EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED) VALUES\n" + ",\n".join(inf[i:i + 500]) + ";\n")
        for i in range(0, len(ver), 500):
            out.write("INSERT INTO T_WC_T2S_MOVIE_VERSION (ID_WIKIDATA, ID_VERSION_TYPE, RUNTIME_MINUTES, VERSION_YEAR, DETAIL, "
                      "EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED) VALUES\n" + ",\n".join(ver[i:i + 500]) + ";\n")
        out.write("\n" + FINISH_SQL + "\n" + REPORT_SQL)
    print(f"{out_path}: {len(inf)} influence rows, {len(ver)} version rows")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["parse", "submit", "fetch", "summary", "sql"])
    ap.add_argument("arg", nargs="?")
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"))
    ap.add_argument("--lang", choices=["en", "fr"], default="en")
    args = ap.parse_args()
    set_lang(args.lang)
    {"parse": lambda: parse(args.arg), "submit": lambda: submit(args.env),
     "fetch": lambda: fetch(args.env), "summary": summary,
     "sql": lambda: sql(args.arg or os.path.join("doc", "sql", f"load-work-facts-{LANG}.sql"))}[args.command]()
