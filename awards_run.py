"""Awards and nominations stated in the awards sections of movie and series pages (WIKIPEDIA-CRAWLER-037), full run.

The pilot (awards_pilot.py, 2026-12-31, 260 pages) kept 1,816 rows with none dropped by the quote
check, at about $0.70 per 1,000 pages. This script runs the same prompt on every movie and series
page with an awards section, English and French. Both languages are read whole: the two pages of a
work often list different festivals, so French is not limited to the works English lacks.

    # the text and the links, exported through the gate (doc/sql/export-awards-text-*.sql)
    uv run --no-project python awards_run.py parse dumpdata/awards-run/export-*.txt
    uv run --no-project --with anthropic python awards_run.py submit
    uv run --no-project --with anthropic python awards_run.py fetch
    uv run --no-project --with anthropic python awards_run.py retry     # answers cut by max_tokens, once
    uv run --no-project python awards_run.py summary
    uv run --no-project python awards_run.py sql          # doc/sql/load-awards-N.sql, run by Philippe (route 2)

The rows go to T_WC_T2S_WIKIPEDIA_AWARD (doc/sql/migration-wikipedia-awards.sql), one per result as
the page states it; the hash of the text read goes to T_WC_T2S_WIKIPEDIA_LLM_READ (task 'awards').
Each row is matched here to an award item when the link of its category, or the names, give one
without guessing (awards_pilot.matched); the load then fills ID_AWARD or ID_NOMINATION from that
item. Carrying the matched results into the award tables is done by tmdb-movie-preprocess.

The awards and nominations we hold (names, items, parents) are read from the reference file of the
pilot, dumpdata/awards-pilot/reference.json (rows AW and NO of sample-awards-pilot.sql).

Work files go to dumpdata/awards-run/ (git-ignored).
"""

import argparse
import base64
import glob
import hashlib
import json
import os
import re
import time
from collections import Counter

import awards_pilot as ap
import production_facts_pilot as pp

WORKDIR = os.path.join("dumpdata", "awards-run")
FILMS = os.path.join(WORKDIR, "films.jsonl")
LINKS = os.path.join(WORKDIR, "links.jsonl")
BATCHES = os.path.join(WORKDIR, "batches.json")
PER_BATCH = 4000
PART_BYTES = 45_000_000
MAX_TOKENS = 32000        # 2 series pages of 50 were cut at 20,000 in the pilot (very long tables)
RETRY_MAX_TOKENS = 64000
PROMPT_VERSION = {"en": "2026-12-31", "fr": "2026-12-31-fr"}

TEXT_ROW = re.compile(r"^\| ([MFST]) +\| (Q\d+) +\| +(\d+) \| +(\d+) \| ([A-Za-z0-9+/=]*) *\| ([A-Za-z0-9+/=]+) *\|$")
LINK_ROW = re.compile(r"^\| L([MFST]) +\| (Q\d+) +\| *([A-Za-z0-9+/=]*) *\| *([A-Za-z0-9+/=]*) *\| *(Q\d+) *\|$")


def parse(paths):
    """Every export file to films.jsonl (the texts) and links.jsonl (link target -> item, per page).
    The files are read line by line: the rows of a page follow each other (ORDER BY Q, O, N)."""
    os.makedirs(WORKDIR, exist_ok=True)
    kept, n_links = Counter(), 0
    with open(FILMS, "w", encoding="utf-8") as out, open(LINKS, "w", encoding="utf-8") as lout:
        for path in paths:
            page, sections, links, link_page = None, {}, {}, None

            def flush_page():
                if page is None:
                    return
                fam, qid = page
                secs = []
                for order in sorted(sections):
                    sec = sections[order]
                    raw = base64.b64decode("".join(p for _, p in sorted(sec["pieces"].items()))).decode("utf-8", "replace")
                    if order == 1:
                        text = pp.clean(raw)
                        if ap.FAMILY_LANG[fam] == "fr":
                            from production_facts_run import strip_infobox_fr
                            text = strip_infobox_fr(text)
                    else:
                        text = ap.clean_awards(raw)
                    secs.append({"order": order, "title": sec["title"], "text": text})
                if any(s["order"] != 1 and s["text"] for s in secs):
                    kept[fam] += 1
                    out.write(json.dumps({"fam": fam, "qid": qid, "sections": secs}, ensure_ascii=False) + "\n")

            def flush_links():
                nonlocal n_links
                if link_page is not None and links:
                    n_links += 1
                    lout.write(json.dumps({"key": f"{link_page[0]}-{link_page[1]}", "links": links}, ensure_ascii=False) + "\n")

            with open(path, encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    line = line.rstrip("\n")
                    m = TEXT_ROW.match(line)
                    if m:
                        fam, qid, order, n, title, piece = m.groups()
                        if (fam, qid) != page:
                            flush_page()
                            page, sections = (fam, qid), {}
                        sec = sections.setdefault(int(order), {"title": "", "pieces": {}})
                        sec["pieces"][int(n)] = piece
                        if title:
                            sec["title"] = ap.b64(title)
                        continue
                    m = LINK_ROW.match(line)
                    if m:
                        fam, qid, target, final, item = m.groups()
                        if (fam, qid) != link_page:
                            flush_links()
                            link_page, links = (fam, qid), {}
                        for t in (ap.b64(target), ap.b64(final)):
                            if t:
                                links[ap.link_key(t)] = item
            flush_page()
            flush_links()
            print(f"{path}: done, {dict(kept)} so far", flush=True)
    print(f"{sum(kept.values())} pages written to {FILMS}: {dict(kept)}; links of {n_links} pages")


def films():
    return ap.load(FILMS)


def request(f, max_tokens=MAX_TOKENS):
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    return Request(custom_id=ap.key(f), params=MessageCreateParamsNonStreaming(
        model=ap.HAIKU["id"], max_tokens=max_tokens,
        system=[{"type": "text", "text": ap.system_of(f["fam"]), "cache_control": {"type": "ephemeral"}}],
        output_config={"effort": ap.HAIKU["effort"], "format": {"type": "json_schema", "schema": ap.SCHEMA}},
        messages=[{"role": "user", "content": pp.film_text(f)}]))


def submit(envfile):
    todo = films()
    done = json.load(open(BATCHES)) if os.path.exists(BATCHES) else []
    start = sum(b["count"] for b in done if not b.get("retry"))
    c = pp.client(envfile)
    for i in range(start, len(todo), PER_BATCH):
        chunk = todo[i:i + PER_BATCH]
        batch = c.messages.batches.create(requests=[request(f) for f in chunk])
        done.append({"id": batch.id, "first": i, "count": len(chunk)})
        with open(BATCHES, "w") as fh:
            json.dump(done, fh, indent=1)
        print(f"batch {batch.id}: pages {i} to {i + len(chunk) - 1}", flush=True)


def fetch(envfile):
    c = pp.client(envfile)
    for b in json.load(open(BATCHES)):
        out_path = os.path.join(WORKDIR, f"answers-{b['id']}.jsonl")
        if os.path.exists(out_path):
            continue
        while c.messages.batches.retrieve(b["id"]).processing_status != "ended":
            time.sleep(60)
        n = Counter()
        tmp = out_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as out:
            for result in c.messages.batches.results(b["id"]):
                n[result.result.type] += 1
                rec = {"qid": result.custom_id, "status": result.result.type, "model": ap.HAIKU["id"]}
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
        os.replace(tmp, out_path)
        print(f"{b['id']}: {dict(n)}", flush=True)


def answers():
    """The last answer of each page: a retry batch comes after the batch it retries."""
    out = {}
    for b in json.load(open(BATCHES)):
        path = os.path.join(WORKDIR, f"answers-{b['id']}.jsonl")
        if os.path.exists(path):
            for r in map(json.loads, open(path, encoding="utf-8")):
                if "answer" in r or r["qid"] not in out:
                    out[r["qid"]] = r
    return out


def retry(envfile):
    """One more batch, with a higher limit, for the pages whose answer was cut by max_tokens."""
    done = json.load(open(BATCHES))
    if any(b.get("retry") for b in done):
        print("retry already submitted")
        return
    cut = {k for k, r in answers().items() if "answer" not in r and r.get("stop_reason") == "max_tokens"}
    todo = [f for f in films() if ap.key(f) in cut]
    if not todo:
        print("no answer cut by max_tokens")
        return
    c = pp.client(envfile)
    batch = c.messages.batches.create(requests=[request(f, RETRY_MAX_TOKENS) for f in todo])
    done.append({"id": batch.id, "first": 0, "count": len(todo), "retry": True})
    with open(BATCHES, "w") as fh:
        json.dump(done, fh, indent=1)
    print(f"retry batch {batch.id}: {len(todo)} pages, max_tokens {RETRY_MAX_TOKENS}")


def page_links():
    return {r["key"]: r["links"] for r in map(json.loads, open(LINKS, encoding="utf-8"))}


def row_key(r):
    parts = [ap.name_key(r["award"]), ap.name_key(r["category"]), r["result"]] + sorted(ap.name_key(x) for x in r["recipients"])
    return hashlib.sha1("|".join(parts).encode("utf-8")).hexdigest()


def summary():
    by_key = {ap.key(f): f for f in films()}
    with open(ap.REFERENCE, encoding="utf-8") as fh:
        ref = json.load(fh)
    links = page_links()
    stat, tok, pages, rows, routes, n_drop = Counter(), Counter(), Counter(), Counter(), Counter(), 0
    for k, r in answers().items():
        stat[r.get("stop_reason") or r["status"]] += 1
        for t in ("input_tokens", "output_tokens", "cache_read", "cache_write"):
            tok[t] += r.get(t, 0)
        f = by_key.get(k)
        if f and "answer" in r:
            kept, d = ap.checked(f, r["answer"])
            n_drop += d
            pages[(f["fam"], bool(kept))] += 1
            for x in kept:
                rows[(f["fam"], x["result"])] += 1
                if x["result"] != "other":
                    qid, how = ap.matched(x, links.get(k, {}), ref)
                    routes[(x["result"], "matched" if qid else "not matched")] += 1
    pin, pout = ap.HAIKU["price"]
    cost = (tok["input_tokens"] * pin + tok["cache_write"] * pin * 1.25 + tok["cache_read"] * pin * 0.1
            + tok["output_tokens"] * pout) / 1e6 / 2
    print(f"pages: {len(by_key)}; answers {dict(stat)}; tokens {dict(tok)}; batch cost about ${cost:.2f}")
    print(f"pages with / without a result: {dict(sorted(pages.items()))}")
    print(f"rows: {dict(sorted(rows.items()))}; dropped by the quote check {n_drop}")
    print(f"matching: {dict(sorted(routes.items()))}")


def q(value):
    if value is None:
        return "NULL"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


# Run after every load, by the .sql of sql() and by the monthly task: the T2S ids of the work, and
# the award or nomination row of the matched item.
FINISH_SQL = """-- T2S ids of the work (every ID_WIKIDATA column is utf8mb4_unicode_ci: no COLLATE on the join).
UPDATE T_WC_T2S_WIKIPEDIA_AWARD w JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = w.ID_WIKIDATA
  SET w.ID_MOVIE = m.ID_MOVIE WHERE w.ID_MOVIE IS NULL AND w.ITEM_TYPE = 'movie';
UPDATE T_WC_T2S_WIKIPEDIA_AWARD w JOIN T_WC_T2S_SERIE s ON s.ID_WIKIDATA = w.ID_WIKIDATA
  SET w.ID_SERIE = s.ID_SERIE WHERE w.ID_SERIE IS NULL AND w.ITEM_TYPE = 'serie';
-- The award we hold for a win, the nomination we hold for a nomination. An item that left the
-- award tables since the row was matched loses its id.
UPDATE T_WC_T2S_WIKIPEDIA_AWARD SET ID_AWARD = NULL, ID_NOMINATION = NULL;
UPDATE T_WC_T2S_WIKIPEDIA_AWARD w JOIN T_WC_T2S_AWARD a ON a.ID_WIKIDATA = w.AWARD_ID_WIKIDATA
  SET w.ID_AWARD = a.ID_AWARD WHERE w.RESULT_CODE = 'won' AND COALESCE(a.DELETED, 0) = 0;
UPDATE T_WC_T2S_WIKIPEDIA_AWARD w JOIN T_WC_T2S_NOMINATION n ON n.ID_WIKIDATA = w.AWARD_ID_WIKIDATA
  SET w.ID_NOMINATION = n.ID_NOMINATION WHERE w.RESULT_CODE = 'nominated' AND COALESCE(n.DELETED, 0) = 0;
"""

REPORT_SQL = """SELECT ITEM_TYPE, LANG, RESULT_CODE, COUNT(*) AS RESULTS, COUNT(DISTINCT ID_WIKIDATA) AS PAGES,
       SUM(AWARD_ID_WIKIDATA IS NOT NULL) AS MATCHED_ITEM, SUM(ID_AWARD IS NOT NULL OR ID_NOMINATION IS NOT NULL) AS WITH_T2S_AWARD,
       SUM(ID_MOVIE IS NOT NULL OR ID_SERIE IS NOT NULL) AS WITH_T2S_WORK
FROM T_WC_T2S_WIKIPEDIA_AWARD GROUP BY ITEM_TYPE, LANG, RESULT_CODE;
SELECT MATCH_ROUTE, COUNT(*) AS RESULTS FROM T_WC_T2S_WIKIPEDIA_AWARD GROUP BY MATCH_ROUTE ORDER BY RESULTS DESC;
SELECT TASK, LANG, COUNT(*) AS PAGES_READ, SUM(ROW_COUNT) AS ROWS_KEPT FROM T_WC_T2S_WIKIPEDIA_LLM_READ WHERE TASK = 'awards' GROUP BY TASK, LANG;
SELECT w.LANG, w.RESULT_CODE, w.AWARD_YEAR, w.AWARD_NAME, w.CATEGORY_NAME, w.MATCH_ROUTE, a.AWARD_NAME AS MATCHED_AWARD
FROM T_WC_T2S_WIKIPEDIA_AWARD w LEFT JOIN T_WC_T2S_AWARD a ON a.ID_WIKIDATA = w.AWARD_ID_WIKIDATA
WHERE w.ID_MOVIE = 589026 ORDER BY w.LANG, w.ID_ROW;
"""


def sql(out_path):
    by_key = {ap.key(f): f for f in films()}
    with open(ap.REFERENCE, encoding="utf-8") as fh:
        ref = json.load(fh)
    links = page_links()
    rows, reads, n_drop, n_match = [], [], 0, 0
    for k, r in sorted(answers().items()):
        f = by_key.get(k)
        if not f or "answer" not in r:
            continue
        lang, kind = ap.FAMILY_LANG[f["fam"]], ap.FAMILY_KIND[f["fam"]]
        kept, d = ap.checked(f, r["answer"])
        n_drop += d
        h = hashlib.sha256(pp.film_text(f).encode("utf-8")).hexdigest()
        reads.append(f"('awards', {q(f['qid'])}, {q(lang)}, {q(h)}, {q(ap.HAIKU['id'])}, {q(PROMPT_VERSION[lang])}, NOW(), "
                     f"{len(kept)}, 0, CURDATE(), NOW())")
        seen = set()
        for order, x in enumerate(kept, 1):
            rk = row_key(x)
            if rk in seen:
                continue
            seen.add(rk)
            item, route = (None, None)
            if x["result"] != "other":
                item, route = ap.matched(x, links.get(k, {}), ref)
            n_match += bool(item)
            ceremony = links.get(k, {}).get(ap.link_key(x["ceremony_link"])) if x["ceremony_link"] else None
            year = x["year"] if isinstance(x["year"], int) and 1880 <= x["year"] <= 2100 else None
            rows.append("(" + ", ".join(q(v) for v in (
                f["qid"], kind, lang, rk, x["award"].strip()[:300], x["award_link"].strip()[:300] or None,
                x["category"].strip()[:300] or None, x["category_link"].strip()[:300] or None,
                x["ceremony_link"].strip()[:300] or None, year,
                " ; ".join(n.strip() for n in x["recipients"] if n.strip())[:1000] or None,
                x["result"], x["result_text"].strip()[:100] or None, x["quote"],
                item, ceremony, route if item else None, order)) + ", 0, CURDATE(), NOW())")
    cols = ("(ID_WIKIDATA, ITEM_TYPE, LANG, ROW_KEY, AWARD_NAME, AWARD_LINK, CATEGORY_NAME, CATEGORY_LINK, CEREMONY_LINK, AWARD_YEAR, "
            "RECIPIENTS, RESULT_CODE, RESULT_TEXT, EVIDENCE, AWARD_ID_WIKIDATA, CEREMONY_ID_WIKIDATA, MATCH_ROUTE, DISPLAY_ORDER, "
            "DELETED, DAT_CREAT, TIM_UPDATED)")
    # GitHub refuses a file above 100 MB and the whole load is 190 MB: numbered parts of at most
    # PART_BYTES. The first one empties the rows it replaces, the last one writes the hashes and the
    # ids, so a load stopped half-way leaves no hash and is simply run again from part 1.
    statements = [f"INSERT IGNORE INTO T_WC_T2S_WIKIPEDIA_AWARD {cols} VALUES\n" + ",\n".join(rows[i:i + 300]) + ";\n"
                  for i in range(0, len(rows), 300)]
    tail = ["INSERT INTO T_WC_T2S_WIKIPEDIA_LLM_READ (TASK, ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_READ, "
            "ROW_COUNT, DELETED, DAT_CREAT, TIM_UPDATED) VALUES\n" + ",\n".join(reads[i:i + 500]) + ";\n"
            for i in range(0, len(reads), 500)]
    parts, size = [[]], 0
    for st in statements + tail:
        n = len(st.encode("utf-8"))
        if size + n > PART_BYTES:
            parts.append([])
            size = 0
        parts[-1].append(st)
        size += n
    for k, part in enumerate(parts, 1):
        path = f"{out_path}-{k}.sql"
        with open(path, "w", encoding="utf-8", newline="\n") as out:
            out.write(f"""-- Awards and nominations stated in the awards sections, part {k} of {len(parts)}: load of the run of
-- {ap.HAIKU['id']} over {len(reads)} movie and series pages, English and French. Generated by awards_run.py sql.
-- RUN THE PARTS IN ORDER, all of them: part 1 empties the rows this load replaces, the last part writes
-- the hashes of the pages read (T_WC_T2S_WIKIPEDIA_LLM_READ, task 'awards') and the T2S ids, then
-- reports. In all: {len(rows)} results in T_WC_T2S_WIKIPEDIA_AWARD, {n_match} matched to an award item. Needs the table of
-- migration-wikipedia-awards.sql. Nothing is written in the award tables themselves.
-- To be run by Philippe (route 2). To start again, run part 1 first.

SET NAMES utf8mb4;

""")
            if k == 1:
                out.write("DELETE FROM T_WC_T2S_WIKIPEDIA_AWARD WHERE ITEM_TYPE IN ('movie', 'serie');\n"
                          "DELETE FROM T_WC_T2S_WIKIPEDIA_LLM_READ WHERE TASK = 'awards';\n\n")
            out.writelines(part)
            out.write("\n" + (FINISH_SQL + "\n" + REPORT_SQL if k == len(parts) else
                              f"SELECT {k} AS PART, COUNT(*) AS RESULTS_SO_FAR FROM T_WC_T2S_WIKIPEDIA_AWARD;\n"))
    print(f"{out_path}-1 to -{len(parts)}.sql: {len(reads)} pages, {len(rows)} results, {n_match} matched to an item, {n_drop} dropped by the quote check")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("command", choices=["parse", "submit", "fetch", "retry", "summary", "sql"])
    parser.add_argument("paths", nargs="*")
    parser.add_argument("--env", default=os.path.join("..", "tmdb-movie-preprocess", ".env"))
    args = parser.parse_args()
    if args.command == "parse":
        parse(sorted(p for pattern in args.paths for p in (glob.glob(pattern) or [pattern])))
    elif args.command == "submit":
        submit(args.env)
    elif args.command == "fetch":
        fetch(args.env)
    elif args.command == "retry":
        retry(args.env)
    elif args.command == "summary":
        summary()
    else:
        sql(args.paths[0] if args.paths else os.path.join("doc", "sql", "load-awards"))
