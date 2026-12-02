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

French pass (--lang fr, 2026-12-01): the French movie pages the English pass did not read
(doc/sql/export-production-facts-text-fr-movie.sql), prompt v3 in its French variant (SYSTEM_V3_FR:
French wordings, quotes copied in French, detail in English), work files in
dumpdata/production-run-fr/, load in doc/sql/load-production-facts-fr.sql (French only adds, see sql()).
The French lead loses its infobox table ("Données clés"), as in reception_labels.py.

    uv run --no-project python production_facts_run.py --lang fr parse dumpdata/production-run-fr/export-fr.txt
    uv run --no-project --with anthropic python production_facts_run.py --lang fr submit --max 6000
"""

import argparse
import json
import os
import re
import time
from collections import Counter

import production_facts_pilot as pilot

WORKDIR = os.path.join("dumpdata", "production-run")
FILMS = os.path.join(WORKDIR, "films-en-movie.jsonl")
BATCHES = os.path.join(WORKDIR, "batches.json")
PER_BATCH = 5000    # requests per batch: the API caps a batch at 100,000 requests or 256 MB, and a request weighs up to about 25 KB
MODEL = pilot.MODELS["haiku-v2"]  # Haiku 5.5, adaptive thinking, effort high; the prompt is v3 below
PROMPT_VERSION = "v3"
LANG = "en"
SYSTEM = pilot.SYSTEM_V3


def set_lang(lang):
    """Work folder, prompt and version of one language; English keeps the paths of the first run."""
    global LANG, WORKDIR, FILMS, BATCHES, SYSTEM, PROMPT_VERSION
    LANG = lang
    if lang == "en":
        return
    WORKDIR = os.path.join("dumpdata", f"production-run-{lang}")
    FILMS = os.path.join(WORKDIR, f"films-{lang}-movie.jsonl")
    BATCHES = os.path.join(WORKDIR, "batches.json")
    SYSTEM = {"fr": pilot.SYSTEM_V3_FR}[lang]
    PROMPT_VERSION = f"v3-{lang}"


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
                    if LANG == "fr":
                        for s in film["sections"]:
                            if s["order"] == 1:
                                s["text"] = strip_infobox_fr(s["text"])
                        line = json.dumps(film, ensure_ascii=False) + "\n"
                    out.write(line)
            os.remove(tmp)
    print(f"{len(seen)} films written to {FILMS}")


def strip_infobox_fr(text):
    """The French lead opens with the title, a caption line or two, "Données clés", the infobox as a
    table (cast, crew, figures: no production fact) and often a line sending to the technical sheet.
    All of it goes, up to the end of the table or of that line. reception_labels.strip_infobox
    allows one line before "Données clés" only; the export of 2026-12-01 showed leads with two
    ("Le Gendarme se marie", "Logo du film."), so this pass reads up to five."""
    m = re.match(r"\A(?:[^\n]*\n){0,5}?Données clés\n+(?:\|.*\n?)+", text)
    if not m:
        return text
    rest = text[m.end():]
    end = re.search(r"(?m)^Pour plus de détails[^\n]*\n?", rest[:600])
    return (rest[end.end():] if end else rest).strip()


PRODUCTION_FR = re.compile(r"production|d[ée]veloppement|tournage|casting|r[ôo]les|interpr[èe]tes|acteurs|gen[èe]se|prises? de vues?")


def by_priority(films):
    """French pass: the films with a production section first, then those with only "Autour du film"
    or "Anecdotes", where production facts are rarer; --max then cuts the less useful ones."""
    if LANG == "en":
        return films
    return sorted(films, key=lambda f: 0 if any(s["order"] != 1 and PRODUCTION_FR.search(s["title"].lower())
                                                 for s in f["sections"]) else 1)


def load_films():
    with open(FILMS, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def submit(envfile, max_films=None):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    films = by_priority(load_films())
    if max_films:
        films = films[:max_films]
    done = json.load(open(BATCHES)) if os.path.exists(BATCHES) else []
    start = sum(b["count"] for b in done)
    c = pilot.client(envfile)
    # The system prompt is the same for every request: marked for caching, so the requests a batch
    # serves while the cache is warm pay the cache-read price for it.
    system = [{"type": "text", "text": SYSTEM, "cache_control": {"type": "ephemeral"}}]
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


# Run after every load, by the .sql of sql() and by wikipedia_llm_auto.py: ids, links and counts.
FINISH_SQL = """-- Movie ids (every ID_WIKIDATA column is utf8mb4_unicode_ci since the collation migration of 2026-11-30: no COLLATE on the join (forcing the other collation there stops either index from being used and the load of 2026-12-01 hung for hours on it)).
UPDATE T_WC_T2S_MOVIE_PRODUCTION_READ r JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = r.ID_WIKIDATA
  SET r.ID_MOVIE = m.ID_MOVIE WHERE r.ID_MOVIE IS NULL;
UPDATE T_WC_T2S_MOVIE_CASTING_CANDIDATE c JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = c.ID_WIKIDATA
  SET c.ID_MOVIE = m.ID_MOVIE WHERE c.ID_MOVIE IS NULL;
UPDATE T_WC_T2S_MOVIE_PRODUCTION_LABEL l JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = l.ID_WIKIDATA
  SET l.ID_MOVIE = m.ID_MOVIE WHERE l.ID_MOVIE IS NULL;

-- Person Qids from the links of the same page: the name is the anchor of a link to a person.
UPDATE T_WC_T2S_MOVIE_CASTING_CANDIDATE c
  JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK k ON k.ID_WIKIDATA = c.ID_WIKIDATA AND k.LANG = c.LANG AND k.ANCHOR = c.PERSON_NAME
  JOIN T_WC_WIKIDATA_PERSON p ON p.ID_WIKIDATA = k.TARGET_ID_WIKIDATA
  SET c.PERSON_ID_WIKIDATA = k.TARGET_ID_WIKIDATA WHERE c.PERSON_ID_WIKIDATA IS NULL;
UPDATE T_WC_T2S_MOVIE_CASTING_CANDIDATE c
  JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK k ON k.ID_WIKIDATA = c.ID_WIKIDATA AND k.LANG = c.LANG AND k.ANCHOR = c.TAKEN_BY_NAME
  JOIN T_WC_WIKIDATA_PERSON p ON p.ID_WIKIDATA = k.TARGET_ID_WIKIDATA
  SET c.TAKEN_BY_ID_WIKIDATA = k.TARGET_ID_WIKIDATA WHERE c.TAKEN_BY_ID_WIKIDATA IS NULL AND c.TAKEN_BY_NAME IS NOT NULL;
UPDATE T_WC_T2S_MOVIE_CASTING_CANDIDATE c JOIN T_WC_T2S_PERSON p ON p.ID_WIKIDATA = c.PERSON_ID_WIKIDATA
  SET c.ID_PERSON = p.ID_PERSON WHERE c.ID_PERSON IS NULL;
UPDATE T_WC_T2S_MOVIE_CASTING_CANDIDATE c JOIN T_WC_T2S_PERSON p ON p.ID_WIKIDATA = c.TAKEN_BY_ID_WIKIDATA
  SET c.TAKEN_BY_ID_PERSON = p.ID_PERSON WHERE c.TAKEN_BY_ID_PERSON IS NULL;

UPDATE T_WC_T2S_CASTING_STATUS s SET s.CANDIDATE_COUNT = (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_CASTING_CANDIDATE c
  WHERE c.ID_CASTING_STATUS = s.ID_CASTING_STATUS AND c.ID_MOVIE IS NOT NULL), s.TIM_UPDATED = NOW();
UPDATE T_WC_T2S_PRODUCTION_LABEL d SET d.MOVIE_COUNT = (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_PRODUCTION_LABEL l
  WHERE l.ID_PRODUCTION_LABEL = d.ID_PRODUCTION_LABEL AND l.ID_MOVIE IS NOT NULL), d.TIM_UPDATED = NOW();
"""

REPORT_SQL = """SELECT COUNT(*) AS FILMS_READ, SUM(ID_MOVIE IS NOT NULL) AS WITH_ID_MOVIE, SUM(CANDIDATE_COUNT > 0) AS WITH_CASTING,
       SUM(LABEL_COUNT > 0) AS WITH_EVENT FROM T_WC_T2S_MOVIE_PRODUCTION_READ;
SELECT COUNT(*) AS CANDIDATES, SUM(ID_MOVIE IS NOT NULL) AS WITH_ID_MOVIE, SUM(PERSON_ID_WIKIDATA IS NOT NULL) AS WITH_PERSON_QID,
       SUM(ID_PERSON IS NOT NULL) AS WITH_ID_PERSON, SUM(TAKEN_BY_NAME IS NOT NULL) AS WITH_TAKEN_BY FROM T_WC_T2S_MOVIE_CASTING_CANDIDATE;
SELECT STATUS_CODE, CANDIDATE_COUNT FROM T_WC_T2S_CASTING_STATUS ORDER BY DISPLAY_ORDER;
SELECT LABEL_CODE, MOVIE_COUNT FROM T_WC_T2S_PRODUCTION_LABEL ORDER BY DISPLAY_ORDER;
"""


def q(value):
    """SQL literal; backslashes doubled, MariaDB reads them as escapes inside strings."""
    if value is None:
        return "NULL"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


def sql(out_path, lang="en"):
    """The load of the answers into the tables of doc/sql/migration-production-facts.sql.

    Replaces this language's rows of the films read. English takes over a row another language
    gave first (ON DUPLICATE KEY UPDATE); another language only adds (INSERT IGNORE), and a person
    already listed for the film is not added again under another status. Then the person ids come
    from the links of the page: a candidate whose name is the anchor of a link to a person gets the
    person's Qid, then the T2S person id (the pilot of 2026-12-01 matched 92 % of names this way).
    """
    import hashlib
    films = {f["qid"]: f for f in load_films()}
    reads, cast, labels, n_drop = [], [], [], 0
    for b in json.load(open(BATCHES)):
        path = os.path.join(WORKDIR, f"answers-{b['id']}.jsonl")
        if not os.path.exists(path):
            continue
        for r in map(json.loads, open(path, encoding="utf-8")):
            film = films.get(r["qid"])
            if not film or "answer" not in r:
                continue
            c, e, d = pilot.checked(film, r["answer"])
            n_drop += d
            text = pilot.film_text(film)
            reads.append(f"({q(r['qid'])}, {q(lang)}, {q(hashlib.sha256(text.encode('utf-8')).hexdigest())}, "
                         f"{q(MODEL['id'])}, {q(PROMPT_VERSION)}, NOW(), {len(c)}, {len(e)}, 0, CURDATE(), NOW())")
            for (_p, status), row in c.items():
                cast.append(f"({q(r['qid'])}, @st_{status}, {q(row['person'][:200])}, {q(row['character'][:300] or None)}, "
                            f"{q((row.get('taken_by') or '')[:200] or None)}, {q(row['quote'])}, {q(lang)}, 0, CURDATE(), NOW())")
            for code, row in e.items():
                labels.append(f"({q(r['qid'])}, @lb_{code}, {q(row['detail'][:500] or None)}, {q(row['quote'])}, {q(lang)}, 0, CURDATE(), NOW())")
    english = lang == "en"
    cast_cols = "(ID_WIKIDATA, ID_CASTING_STATUS, PERSON_NAME, CHARACTER_NAME, TAKEN_BY_NAME, EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED)"
    label_cols = "(ID_WIKIDATA, ID_PRODUCTION_LABEL, DETAIL, EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED)"
    with open(out_path, "w", encoding="utf-8", newline="\n") as out:
        out.write(f"""-- Production facts: load of the run of {MODEL['id']} (prompt {PROMPT_VERSION}) over {len(reads)} movie pages
-- in language '{lang}'. Generated by production_facts_run.py sql; needs the tables of
-- migration-production-facts.sql. Writes T_WC_T2S_MOVIE_PRODUCTION_READ ({len(reads)} rows),
-- T_WC_T2S_MOVIE_CASTING_CANDIDATE ({len(cast)} rows) and T_WC_T2S_MOVIE_PRODUCTION_LABEL
-- ({len(labels)} rows), replacing this language's rows of the same films, then fills the movie and
-- person ids and the counts. To be run by Philippe (writes T2S tables).

SET NAMES utf8mb4;

""")
        for s in pilot.STATUSES:
            if s != "cast_instead":
                out.write(f"SET @st_{s} = (SELECT ID_CASTING_STATUS FROM T_WC_T2S_CASTING_STATUS WHERE STATUS_CODE = '{s}');\n")
        for code in pilot.EVENTS:
            out.write(f"SET @lb_{code} = (SELECT ID_PRODUCTION_LABEL FROM T_WC_T2S_PRODUCTION_LABEL WHERE LABEL_CODE = '{code}');\n")
        out.write("\nCREATE TEMPORARY TABLE TMP_PRODUCTION_QID (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY) "
                  "DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;\n")
        qids = [x.split(",", 1)[0][1:] for x in reads]
        for i in range(0, len(qids), 2000):
            out.write("INSERT INTO TMP_PRODUCTION_QID VALUES " + ", ".join(f"({x})" for x in qids[i:i + 2000]) + ";\n")
        out.write(f"""
DELETE c FROM T_WC_T2S_MOVIE_CASTING_CANDIDATE c JOIN TMP_PRODUCTION_QID t ON t.ID_WIKIDATA = c.ID_WIKIDATA WHERE c.LANG = {q(lang)};
DELETE l FROM T_WC_T2S_MOVIE_PRODUCTION_LABEL l JOIN TMP_PRODUCTION_QID t ON t.ID_WIKIDATA = l.ID_WIKIDATA WHERE l.LANG = {q(lang)};
DELETE r FROM T_WC_T2S_MOVIE_PRODUCTION_READ r JOIN TMP_PRODUCTION_QID t ON t.ID_WIKIDATA = r.ID_WIKIDATA WHERE r.LANG = {q(lang)};

""")
        for i in range(0, len(reads), 500):
            out.write("INSERT INTO T_WC_T2S_MOVIE_PRODUCTION_READ (ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_READ, "
                      "CANDIDATE_COUNT, LABEL_COUNT, DELETED, DAT_CREAT, TIM_UPDATED) VALUES\n" + ",\n".join(reads[i:i + 500]) + ";\n")
        upd = "\nON DUPLICATE KEY UPDATE {}, LANG = VALUES(LANG), TIM_UPDATED = NOW();\n"
        if english:
            for i in range(0, len(cast), 500):
                out.write(f"INSERT INTO T_WC_T2S_MOVIE_CASTING_CANDIDATE {cast_cols} VALUES\n" + ",\n".join(cast[i:i + 500])
                          + upd.format("CHARACTER_NAME = VALUES(CHARACTER_NAME), TAKEN_BY_NAME = VALUES(TAKEN_BY_NAME), EVIDENCE = VALUES(EVIDENCE)"))
            for i in range(0, len(labels), 500):
                out.write(f"INSERT INTO T_WC_T2S_MOVIE_PRODUCTION_LABEL {label_cols} VALUES\n" + ",\n".join(labels[i:i + 500])
                          + upd.format("DETAIL = VALUES(DETAIL), EVIDENCE = VALUES(EVIDENCE)"))
        else:
            out.write("CREATE TEMPORARY TABLE TMP_NEW_CAST LIKE T_WC_T2S_MOVIE_CASTING_CANDIDATE;\n")
            for i in range(0, len(cast), 500):
                out.write(f"INSERT IGNORE INTO TMP_NEW_CAST {cast_cols} VALUES\n" + ",\n".join(cast[i:i + 500]) + ";\n")
            out.write(f"""DELETE n FROM TMP_NEW_CAST n WHERE EXISTS (SELECT 1 FROM T_WC_T2S_MOVIE_CASTING_CANDIDATE c
  WHERE c.ID_WIKIDATA = n.ID_WIKIDATA AND c.PERSON_NAME = n.PERSON_NAME AND c.LANG <> {q(lang)});
INSERT IGNORE INTO T_WC_T2S_MOVIE_CASTING_CANDIDATE {cast_cols}
  SELECT ID_WIKIDATA, ID_CASTING_STATUS, PERSON_NAME, CHARACTER_NAME, TAKEN_BY_NAME, EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED FROM TMP_NEW_CAST;
""")
            for i in range(0, len(labels), 500):
                out.write(f"INSERT IGNORE INTO T_WC_T2S_MOVIE_PRODUCTION_LABEL {label_cols} VALUES\n" + ",\n".join(labels[i:i + 500]) + ";\n")
        out.write("\n" + FINISH_SQL + "\n" + REPORT_SQL)
    print(f"{out_path}: {len(reads)} films, {len(cast)} casting rows, {len(labels)} event rows, {n_drop} dropped by the quote check")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["parse", "submit", "fetch", "summary", "sql"])
    ap.add_argument("paths", nargs="*", help="export result files, for parse")
    ap.add_argument("--lang", default="en", choices=["en", "fr"])
    ap.add_argument("--max", type=int, default=None, help="submit: the first N films only (budget)")
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"),
                    help="file holding ANTHROPIC_API_KEY when the environment does not")
    args = ap.parse_args()
    set_lang(args.lang)
    if args.command == "parse":
        parse(args.paths)
    elif args.command == "submit":
        submit(args.env, args.max)
    elif args.command == "fetch":
        fetch(args.env)
    elif args.command == "sql":
        sql(args.paths[0] if args.paths else os.path.join("doc", "sql", f"load-production-facts-{LANG}.sql"), LANG)
    else:
        summary()
