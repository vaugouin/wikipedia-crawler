"""Critical reception labels of movies, read from the English Wikipedia pages, then from the French ones.

Claude Haiku 5.5 (thinking on, Message Batches API) reads, for each film, the lead and the
reception, box office, legacy, controversy and censorship sections, and returns the labels the
text states in words, each with the sentence that states it, plus the Rotten Tomatoes, Metacritic
and CinemaScore figures the page quotes. A label is kept only when its quote is in the text.

The prompt, the answer schema and the quote check are those of reception_labels_pilot.py, which
measured them on 543 films (2026-11-28: same labels as Sonnet 5.5 on 90 % of the films with
thinking on, 70 % with thinking off, so thinking stays on). They are imported from there so that
the pilot and the run cannot drift apart.

Which films are read again: T_WC_T2S_MOVIE_RECEPTION.TEXT_HASH holds the SHA-256 of the exact
text that was sent to the model. That text is the lead without its infobox and the sections
named above, and nothing else: an edit to the plot, the cast, the infobox or a link target
leaves the hash unchanged and costs nothing; an edit to a sentence the model reads changes it.

Two ways to run it.

1. On the VPS, with the database (what `wikipedia_dump_ingest.py --auto` calls once a monthly
   snapshot is ingested whole, and what can be run by hand in the same container):

    python reception_labels.py auto             # label the films whose text changed, write the tables
    python reception_labels.py auto --dry-run   # count them, send nothing, write nothing

   It needs ANTHROPIC_API_KEY in the container's env file and does nothing without it.

2. Without database access (the first run of 2026-11-28, from the PC): the text comes from the
   result of doc/sql/extract-reception-labels-text.sql, the labels leave as a .sql of INSERTs.

    uv run --with anthropic python reception_labels.py parse <result of the extraction query>
    uv run --with anthropic python reception_labels.py submit     # one batch per 10,000 films
    uv run --with anthropic python reception_labels.py fetch      # waits, saves the answers, prints the cost
    uv run --with anthropic python reception_labels.py sql        # doc/sql/load-reception-labels.sql

Languages (2026-12-01). A label is a fact about the film whatever the language of the page, so
T_WC_T2S_MOVIE_RECEPTION_LABEL keeps one row per film and label (its unique key leaves LANG out) and
LANG says which page gave it. English comes first and takes precedence; `--lang fr` (French prompt
reception_labels_pilot.SYSTEM_FR, text from doc/sql/extract-reception-labels-text-fr.sql) only adds
what the English page does not state:
- a French label already given by English is ignored (INSERT IGNORE), and its countries with it;
- a French critics verdict is ignored when the film has one from English (one verdict per film),
  and an English verdict removes a French one;
- an English label that French gave first takes the row over (ON DUPLICATE KEY UPDATE);
- rerunning one language deletes and rewrites only that language's rows.
T_WC_T2S_MOVIE_RECEPTION keeps one read row per film and language, with each page's own scale.
    python reception_labels.py auto --lang fr
    uv run --with anthropic python reception_labels.py parse <result of the French query> --lang fr   (and so on)

Work files go to dumpdata/reception-labels/ (dumpdata/reception-labels-fr/ for French; git-ignored). submit skips the films that already
have an answer or a pending batch, so an interrupted run is resumed by running it again.
"""

import argparse
import base64
import glob
import hashlib
import json
import os
import re
import time
from collections import Counter, defaultdict

import reception_countries
import reception_labels_pilot as pilot

WORKDIR = os.path.join("dumpdata", "reception-labels")
FILMS = os.path.join(WORKDIR, "films.jsonl")
BATCH_SIZE = 10000          # the API takes 100,000 requests or 256 MB per batch; a request is about 12 KB
MODEL = pilot.MODELS["haiku-think"]
PROMPT_VERSION = "2026-11-28"
LANG = "en"
SCALE = {code: i + 1 for i, code in enumerate(pilot.CRITICS_SCALE)}
# Labels whose DETAIL names places: their countries also go to T_WC_T2S_MOVIE_RECEPTION_LABEL_COUNTRY
# as ISO codes (reception_countries.py), so text-to-SQL filters a ban by country without a LIKE.
COUNTRY_CODES = ("banned", "censored")
# Asked by the prompt but never found by either model in the pilot: not loaded.
DROPPED_CODES = {"reputation_declined"}

# auto refuses to send more films than this in one run (a month of Wikipedia edits changes a few
# thousand reception texts; tens of thousands mean the text is built differently than at the
# previous run, and every film sent is paid for), or to delete the labels of more than
# AUTO_MAX_GONE films that no longer have a reception section. --force overrides both.
AUTO_MAX_CHANGED = int(os.getenv("RECEPTION_LABELS_MAX_CHANGED") or 8000)
AUTO_MAX_GONE = int(os.getenv("RECEPTION_LABELS_MAX_GONE") or 1500)
# Same title tests as doc/sql/extract-reception-labels-text.sql: SENT is what the model reads
# besides the lead, QUALIFIES is what makes a film worth reading at all.
SENT = re.compile(r"recep|critic|respon|review|box office|legacy|impact|controvers|censor|banned", re.I)
QUALIFIES = re.compile(r"recep|critic|respon|review|box office|legacy|impact", re.I)
PENDING = os.path.join(WORKDIR, "auto-pending.json")
SYSTEM = pilot.SYSTEM
SENT_EN, QUALIFIES_EN = SENT, QUALIFIES
# French titles of the same sections (accents optional, as LIKE is accent-insensitive in the query).
SENT_FR = re.compile(r"accueil|critique|box.office|r[ée]ception|post[ée]rit[ée]|h[ée]ritage|controverse|pol[ée]mique|censure|interdiction|exploitation", re.I)
QUALIFIES_FR = re.compile(r"accueil|critique|box.office|r[ée]ception|post[ée]rit[ée]|h[ée]ritage|exploitation", re.I)


def set_lang(lang):
    """Point the module at one language: work folder, prompt, prompt version, section titles."""
    global LANG, WORKDIR, FILMS, PENDING, SYSTEM, PROMPT_VERSION, SENT, QUALIFIES
    if lang == "en":
        LANG, SYSTEM, PROMPT_VERSION, SENT, QUALIFIES = "en", pilot.SYSTEM, "2026-11-28", SENT_EN, QUALIFIES_EN
        WORKDIR = os.path.join("dumpdata", "reception-labels")
    elif lang == "fr":
        LANG, SYSTEM, PROMPT_VERSION, SENT, QUALIFIES = "fr", pilot.SYSTEM_FR, "2026-12-01-fr", SENT_FR, QUALIFIES_FR
        WORKDIR = os.path.join("dumpdata", "reception-labels-fr")
    else:
        raise SystemExit(f"no prompt for language {lang!r}")
    FILMS = os.path.join(WORKDIR, "films.jsonl")
    PENDING = os.path.join(WORKDIR, "auto-pending.json")


def strip_infobox(text):
    """Drop the infobox list that opens the lead (nearly half of the lead's characters in the
    pilot): cast, crew and figures, from which no label may be derived."""
    text = re.sub(r"\AInfobox\n+(?:- .*\n?)+", "", text)
    # French pages: the title line, "Données clés", the infobox as a table, and the line that sends
    # to the technical sheet. Never matches an English lead, so English hashes do not change.
    text = re.sub(r"\A(?:[^\n]*\n)?Données clés\n+(?:\|.*\n?)+\s*(?:Pour plus de détails[^\n]*\n?)?", "", text)
    return text.strip()


def build_text(raw):
    """The text sent to the model, from the film's sections joined as "## title\\ncontent"
    (lead first). Markdown links and emphasis are removed, and the lead loses its infobox."""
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
    return "\n\n".join(parts)


def text_hash(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def parse(path):
    """Result of the extraction query to films.jsonl. Rows are `| Qid | piece | hash | base64 |`
    (the hash column, computed in SQL over the raw sections, is not used: TEXT_HASH is taken
    over the text really sent)."""
    row = re.compile(r"^\| (Q\d+) +\| +(\d+) \| ([0-9a-f]{64}|) *\| ([A-Za-z0-9+/=]+) *\|$")
    pieces = defaultdict(dict)
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            m = row.match(line.rstrip("\n"))
            if m:
                pieces[m.group(1)][int(m.group(2))] = m.group(4)
    os.makedirs(WORKDIR, exist_ok=True)
    chars = 0
    with open(FILMS, "w", encoding="utf-8") as out:
        for qid in sorted(pieces, key=lambda q: int(q[1:])):
            raw = base64.b64decode("".join(p for _, p in sorted(pieces[qid].items()))).decode("utf-8", "replace")
            text = build_text(raw)
            chars += len(text)
            out.write(json.dumps({"qid": qid, "text": text}, ensure_ascii=False) + "\n")
    print(f"{len(pieces)} films written to {FILMS}, {chars // max(1, len(pieces))} characters per film")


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


def create_batches(c, films):
    """One batch per BATCH_SIZE films ({"qid", "text"}); returns the batch ids."""
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    ids = []
    for i in range(0, len(films), BATCH_SIZE):
        chunk = films[i:i + BATCH_SIZE]
        requests = [Request(custom_id=f["qid"], params=MessageCreateParamsNonStreaming(
            model=MODEL["id"], max_tokens=MODEL["max_tokens"], system=SYSTEM,
            output_config={"effort": MODEL["effort"], "format": {"type": "json_schema", "schema": pilot.SCHEMA}},
            messages=[{"role": "user", "content": f["text"]}])) for f in chunk]
        batch = c.messages.batches.create(requests=requests)
        with open(os.path.join(WORKDIR, f"batch-{batch.id}.json"), "w") as fh:
            json.dump({"id": batch.id, "qids": [f["qid"] for f in chunk]}, fh)
        print(f"batch {batch.id} created, {len(chunk)} films", flush=True)
        ids.append(batch.id)
    return ids


def batch_results(c, batch_id):
    """Wait for the batch to end, then yield one record per request."""
    while True:
        batch = c.messages.batches.retrieve(batch_id)
        if batch.processing_status == "ended":
            break
        print(f"{batch_id}: {batch.request_counts.processing} still processing", flush=True)
        time.sleep(60)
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
        yield rec


def cost(tin, tout):
    return (tin * MODEL["price"][0] + tout * MODEL["price"][1]) / 1e6 / 2


def submit(envfile, limit=None):
    done = set(load_answers())
    for path in batch_files():
        with open(path) as fh:
            meta = json.load(fh)
        if not os.path.exists(os.path.join(WORKDIR, f"answers-{meta['id']}.jsonl")):
            done.update(meta["qids"])           # still pending: do not send twice
    todo = [f for f in load_films() if f["qid"] not in done and f["text"]][:limit]
    create_batches(pilot.client(envfile), todo)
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
            with open(out_path + ".tmp", "w", encoding="utf-8") as out:
                for rec in batch_results(c, batch_id):
                    out.write(json.dumps(rec, ensure_ascii=False) + "\n")
            os.replace(out_path + ".tmp", out_path)
        with open(out_path, encoding="utf-8") as fh:
            for rec in map(json.loads, fh):
                total["usable" if "answer" in rec else rec.get("stop_reason") or rec["status"]] += 1
                tin += rec.get("input_tokens", 0)
                tout += rec.get("output_tokens", 0)
    print(f"{dict(total)}; {tin:,} tokens in, {tout:,} out; batch cost ${cost(tin, tout):.2f}")


def small(value, top):
    return value if isinstance(value, int) and 0 <= value <= top else None


def checked(text, answer):
    """What is stored for a film: (labels kept by code, critics scale or None, labels dropped,
    the four scores). A label is dropped when its quote is not in the text, when it repeats a
    code, or when it is a second verdict of the critics scale (the first one given is kept)."""
    norm_text = pilot.norm(text)
    kept, scale, dropped = {}, None, 0
    for lab in answer.get("labels", []):
        code = lab["code"]
        if code in DROPPED_CODES or code in kept or not lab["quote"] or pilot.norm(lab["quote"]) not in norm_text \
                or (code in SCALE and scale is not None):
            dropped += 1
            continue
        if code in SCALE:
            scale = SCALE[code]
        kept[code] = lab
    cs = answer.get("cinemascore")
    scores = (small(answer.get("rotten_tomatoes_pct"), 100), small(answer.get("rotten_tomatoes_reviews"), 100000),
              small(answer.get("metacritic_score"), 100), cs if cs in pilot.CINEMASCORE else None)
    return kept, scale, dropped, scores


def q(value):
    """SQL literal. Backslashes are doubled: MariaDB reads them as escapes inside strings."""
    if value is None:
        return "NULL"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


# Before the collation migration of 2026-11-30, T_WC_T2S_MOVIE.ID_WIKIDATA was utf8mb4_general_ci and
# the join needed a COLLATE. Since then every ID_WIKIDATA column is utf8mb4_unicode_ci: no COLLATE on the join (forcing the other collation there stops either index from being used and the load of 2026-12-01 hung for hours on it).
FINISH_SQL = [
    "UPDATE T_WC_T2S_MOVIE_RECEPTION r JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = r.ID_WIKIDATA "
    "SET r.ID_MOVIE = m.ID_MOVIE WHERE r.ID_MOVIE IS NULL",
    "UPDATE T_WC_T2S_MOVIE_RECEPTION_LABEL l JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = l.ID_WIKIDATA "
    "SET l.ID_MOVIE = m.ID_MOVIE WHERE l.ID_MOVIE IS NULL",
    "UPDATE T_WC_T2S_MOVIE_RECEPTION_LABEL_COUNTRY c JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = c.ID_WIKIDATA "
    "SET c.ID_MOVIE = m.ID_MOVIE WHERE c.ID_MOVIE IS NULL",
    "UPDATE T_WC_T2S_RECEPTION_LABEL d SET d.MOVIE_COUNT = (SELECT COUNT(*) FROM T_WC_T2S_MOVIE_RECEPTION_LABEL l "
    "WHERE l.ID_RECEPTION_LABEL = d.ID_RECEPTION_LABEL AND l.ID_MOVIE IS NOT NULL), d.TIM_UPDATED = NOW()",
]


def sql(out_path):
    films = {f["qid"]: f for f in load_films()}
    answers = load_answers()
    runs, labels, countries, counts, dropped = [], [], [], Counter(), 0
    for qid, rec in sorted(answers.items(), key=lambda kv: int(kv[0][1:])):
        film = films.get(qid)
        if not film:
            continue
        kept, scale, d, scores = checked(film["text"], rec["answer"])
        dropped += d
        for code, lab in kept.items():
            counts[code] += 1
            labels.append(f"({q(qid)}, @{code}, {q(lab['detail'][:500] or None)}, {q(lab['quote'])}, {q(LANG)}, 0, CURDATE(), NOW())")
            for country, scope in label_countries(code, lab).items():
                countries.append(f"({q(qid)}, @{code}, {q(country)}, {q(scope)}, 0, CURDATE(), NOW())")
        runs.append(f"({q(qid)}, {q(LANG)}, {q(text_hash(film['text']))}, {q(MODEL['id'])}, {q(PROMPT_VERSION)}, NOW(), {len(kept)}, "
                    f"{q(scale)}, {', '.join(q(s) for s in scores)}, 0, CURDATE(), NOW())")
    codes = [c for c in pilot.LABELS if c not in DROPPED_CODES]
    with open(out_path, "w", encoding="utf-8", newline="\n") as out:
        out.write(f"""-- Critical reception labels: load of the run of {MODEL['id']} (prompt {PROMPT_VERSION}) over
-- {len(runs)} movie pages in language '{LANG}'. Generated by reception_labels.py sql; needs the tables of
-- migration-reception-labels.sql. Writes T_WC_T2S_MOVIE_RECEPTION ({len(runs)} rows, one per film
-- read) and T_WC_T2S_MOVIE_RECEPTION_LABEL ({len(labels)} rows), replacing the rows of the same
-- films, then fills ID_MOVIE and the film count of each label. To be run by Philippe.

SET NAMES utf8mb4;

-- The hash is taken over the text really sent to the model (lead without infobox, reception
-- sections without link targets), not over the raw sections as the migration first said.
ALTER TABLE T_WC_T2S_MOVIE_RECEPTION MODIFY `TEXT_HASH` char(64) DEFAULT NULL
  COMMENT 'SHA-256 of the exact text sent to the model (reception_labels.py build_text); a film is read again when it changes';

""")
        for code in codes:
            out.write(f"SET @{code} = (SELECT ID_RECEPTION_LABEL FROM T_WC_T2S_RECEPTION_LABEL WHERE LABEL_CODE = '{code}');\n")
        # The collation is explicit: the server default (utf8mb4_general_ci) fails the joins with the
        # reception tables (utf8mb4_unicode_ci) with error 1267, as the deletes of the French load did
        # on 2026-12-01.
        out.write("\nCREATE TEMPORARY TABLE TMP_RECEPTION_QID (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY) "
                  "DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;\n")
        qids = [r.split(",", 1)[0][1:] for r in runs]
        for i in range(0, len(qids), 2000):
            out.write("INSERT INTO TMP_RECEPTION_QID VALUES " + ", ".join(f"({x})" for x in qids[i:i + 2000]) + ";\n")
        out.write(f"""
-- Only this language's rows are replaced: the other language's labels stay.
DELETE c FROM T_WC_T2S_MOVIE_RECEPTION_LABEL_COUNTRY c JOIN T_WC_T2S_MOVIE_RECEPTION_LABEL l
  ON l.ID_WIKIDATA = c.ID_WIKIDATA AND l.ID_RECEPTION_LABEL = c.ID_RECEPTION_LABEL
  JOIN TMP_RECEPTION_QID t ON t.ID_WIKIDATA = l.ID_WIKIDATA WHERE l.LANG = {q(LANG)};
DELETE l FROM T_WC_T2S_MOVIE_RECEPTION_LABEL l JOIN TMP_RECEPTION_QID t ON t.ID_WIKIDATA = l.ID_WIKIDATA WHERE l.LANG = {q(LANG)};
DELETE r FROM T_WC_T2S_MOVIE_RECEPTION r JOIN TMP_RECEPTION_QID t ON t.ID_WIKIDATA = r.ID_WIKIDATA WHERE r.LANG = {q(LANG)};

""")
        for i in range(0, len(runs), 500):
            out.write("INSERT INTO T_WC_T2S_MOVIE_RECEPTION (ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_LABELED, LABEL_COUNT, "
                      "CRITICS_SCALE, ROTTEN_TOMATOES_PCT, ROTTEN_TOMATOES_REVIEWS, METACRITIC_SCORE, CINEMASCORE, DELETED, DAT_CREAT, TIM_UPDATED) VALUES\n"
                      + ",\n".join(runs[i:i + 500]) + ";\n")
        cols = "(ID_WIKIDATA, ID_RECEPTION_LABEL, DETAIL, EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED)"
        ccols = "(ID_WIKIDATA, ID_RECEPTION_LABEL, COUNTRY_CODE, SCOPE, DELETED, DAT_CREAT, TIM_UPDATED)"
        verdicts = ", ".join(f"@{c}" for c in pilot.CRITICS_SCALE)
        if LANG == "en":
            # English takes over a row French gave first, and its verdict removes a French one.
            for i in range(0, len(labels), 500):
                out.write(f"INSERT INTO T_WC_T2S_MOVIE_RECEPTION_LABEL {cols} VALUES\n" + ",\n".join(labels[i:i + 500])
                          + "\nON DUPLICATE KEY UPDATE DETAIL = VALUES(DETAIL), EVIDENCE = VALUES(EVIDENCE), LANG = VALUES(LANG), TIM_UPDATED = NOW();\n")
            out.write(f"""DELETE l FROM T_WC_T2S_MOVIE_RECEPTION_LABEL l JOIN TMP_RECEPTION_QID t ON t.ID_WIKIDATA = l.ID_WIKIDATA
WHERE l.LANG <> 'en' AND l.ID_RECEPTION_LABEL IN ({verdicts}) AND EXISTS (SELECT 1 FROM (SELECT ID_WIKIDATA FROM T_WC_T2S_MOVIE_RECEPTION_LABEL
  WHERE LANG = 'en' AND ID_RECEPTION_LABEL IN ({verdicts})) e WHERE e.ID_WIKIDATA = l.ID_WIKIDATA);
""")
            for i in range(0, len(countries), 500):
                out.write(f"INSERT IGNORE INTO T_WC_T2S_MOVIE_RECEPTION_LABEL_COUNTRY {ccols} VALUES\n" + ",\n".join(countries[i:i + 500]) + ";\n")
        else:
            # Another language only adds: what English states is ignored, and so is a verdict
            # when the film already has one. Countries follow only the labels really added.
            out.write("CREATE TEMPORARY TABLE TMP_NEW_LABEL LIKE T_WC_T2S_MOVIE_RECEPTION_LABEL;\n"
                      "CREATE TEMPORARY TABLE TMP_NEW_COUNTRY LIKE T_WC_T2S_MOVIE_RECEPTION_LABEL_COUNTRY;\n")
            for i in range(0, len(labels), 500):
                out.write(f"INSERT INTO TMP_NEW_LABEL {cols} VALUES\n" + ",\n".join(labels[i:i + 500]) + ";\n")
            for i in range(0, len(countries), 500):
                out.write(f"INSERT IGNORE INTO TMP_NEW_COUNTRY {ccols} VALUES\n" + ",\n".join(countries[i:i + 500]) + ";\n")
            out.write(f"""DELETE n FROM TMP_NEW_LABEL n WHERE n.ID_RECEPTION_LABEL IN ({verdicts})
  AND EXISTS (SELECT 1 FROM T_WC_T2S_MOVIE_RECEPTION_LABEL l WHERE l.ID_WIKIDATA = n.ID_WIKIDATA AND l.ID_RECEPTION_LABEL IN ({verdicts}));
INSERT IGNORE INTO T_WC_T2S_MOVIE_RECEPTION_LABEL {cols}
  SELECT ID_WIKIDATA, ID_RECEPTION_LABEL, DETAIL, EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED FROM TMP_NEW_LABEL;
INSERT IGNORE INTO T_WC_T2S_MOVIE_RECEPTION_LABEL_COUNTRY {ccols}
  SELECT c.ID_WIKIDATA, c.ID_RECEPTION_LABEL, c.COUNTRY_CODE, c.SCOPE, c.DELETED, c.DAT_CREAT, c.TIM_UPDATED FROM TMP_NEW_COUNTRY c
  JOIN T_WC_T2S_MOVIE_RECEPTION_LABEL l ON l.ID_WIKIDATA = c.ID_WIKIDATA AND l.ID_RECEPTION_LABEL = c.ID_RECEPTION_LABEL
  WHERE l.LANG = {q(LANG)};
""")
        out.write("\n" + ";\n".join(FINISH_SQL) + """;

SELECT COUNT(*) AS FILMS_READ, SUM(ID_MOVIE IS NOT NULL) AS WITH_ID_MOVIE, SUM(LABEL_COUNT > 0) AS WITH_A_LABEL, SUM(CRITICS_SCALE IS NOT NULL) AS WITH_CRITICS_VERDICT,
       SUM(ROTTEN_TOMATOES_PCT IS NOT NULL) AS WITH_ROTTEN_TOMATOES, SUM(METACRITIC_SCORE IS NOT NULL) AS WITH_METACRITIC, SUM(CINEMASCORE IS NOT NULL) AS WITH_CINEMASCORE
FROM T_WC_T2S_MOVIE_RECEPTION;
SELECT d.LABEL_CODE, d.MOVIE_COUNT, COUNT(l.ID_ROW) AS PAGES FROM T_WC_T2S_RECEPTION_LABEL d LEFT JOIN T_WC_T2S_MOVIE_RECEPTION_LABEL l ON l.ID_RECEPTION_LABEL = d.ID_RECEPTION_LABEL GROUP BY d.ID_RECEPTION_LABEL ORDER BY d.DISPLAY_ORDER;
""")
    print(f"{out_path}: {len(runs)} films, {len(labels)} labels kept, {dropped} dropped")
    for code in codes:
        print(f"  {code:20} {counts[code]}")


# --- auto: with the database, on the VPS --------------------------------------------------

def db_films(cursor):
    """Yield (qid, text sent) for every English movie page that has a reception, box office or
    legacy section. Walks the (ID_WIKIDATA, LANG, DISPLAY_ORDER) key by two-character Qid prefix,
    like the extraction query, and joins the sections the same way (14,000 characters per
    section, 60,000 per film)."""
    for prefix in range(10, 100):
        cursor.execute(
            "SELECT ID_WIKIDATA, DISPLAY_ORDER, TITLE, LEFT(COALESCE(CONTENT_MD, CONTENT, ''), 14000) AS C "
            "FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION FORCE INDEX (UQ_ID_WIKIDATA_LANG_DISPLAY_ORDER) "
            "WHERE ID_WIKIDATA LIKE %s AND LANG = %s AND ITEM_TYPE = 'movie' "
            "ORDER BY ID_WIKIDATA, DISPLAY_ORDER", (f"Q{prefix}%", LANG))
        current, parts, qualifies = None, [], False

        def flush():
            if current and qualifies:
                return current, build_text("\n\n".join(parts)[:60000])
            return None

        for row in cursor.fetchall():
            if row["ID_WIKIDATA"] != current:
                film = flush()
                if film:
                    yield film
                current, parts, qualifies = row["ID_WIKIDATA"], [], False
            title, lead = row["TITLE"] or "", row["DISPLAY_ORDER"] == 1
            if lead or SENT.search(title):
                parts.append(f"## {title}\n{row['C']}")
                qualifies = qualifies or (not lead and bool(QUALIFIES.search(title)))
        film = flush()
        if film:
            yield film


def label_countries(code, lab):
    """{country code: scope} of a banned or censored label, {} for the other labels.

    A place no table knows goes to the LLM of reception_countries; what it cannot place either
    is printed, so the film keeps its label and only loses that country.
    """
    if code not in COUNTRY_CODES or not lab.get("detail"):
        return {}
    found, unknown = reception_countries.detail_to_countries(lab["detail"])
    if unknown:
        print(f"reception countries: no country for {unknown} in {lab['detail']!r}")
    return found


def delete_film(cursor, qid):
    """The film's rows of this language only: the other language's labels stay."""
    cursor.execute("DELETE c FROM T_WC_T2S_MOVIE_RECEPTION_LABEL_COUNTRY c JOIN T_WC_T2S_MOVIE_RECEPTION_LABEL l "
                   "ON l.ID_WIKIDATA = c.ID_WIKIDATA AND l.ID_RECEPTION_LABEL = c.ID_RECEPTION_LABEL "
                   "WHERE c.ID_WIKIDATA = %s AND l.LANG = %s", (qid, LANG))
    cursor.execute("DELETE FROM T_WC_T2S_MOVIE_RECEPTION_LABEL WHERE ID_WIKIDATA = %s AND LANG = %s", (qid, LANG))
    cursor.execute("DELETE FROM T_WC_T2S_MOVIE_RECEPTION WHERE ID_WIKIDATA = %s AND LANG = %s", (qid, LANG))


def has_verdict(cursor, label_ids, qid):
    """True when the film already has a critics verdict (labels 1 to 5), from any language."""
    ids = [label_ids[c] for c in SCALE if c in label_ids]
    cursor.execute(f"SELECT COUNT(*) AS N FROM T_WC_T2S_MOVIE_RECEPTION_LABEL WHERE ID_WIKIDATA = %s "
                   f"AND ID_RECEPTION_LABEL IN ({', '.join(['%s'] * len(ids))})", (qid, *ids))
    return cursor.fetchone()["N"] > 0


def write_film(cursor, label_ids, qid, text, answer):
    """Replace the film's rows by what this answer gives. Returns the number of labels dropped."""
    kept, scale, dropped, scores = checked(text, answer)
    delete_film(cursor, qid)
    cursor.execute(
        "INSERT INTO T_WC_T2S_MOVIE_RECEPTION (ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_LABELED, LABEL_COUNT, "
        "CRITICS_SCALE, ROTTEN_TOMATOES_PCT, ROTTEN_TOMATOES_REVIEWS, METACRITIC_SCORE, CINEMASCORE, DELETED, DAT_CREAT, TIM_UPDATED) "
        "VALUES (%s, %s, %s, %s, %s, NOW(), %s, %s, %s, %s, %s, %s, 0, CURDATE(), NOW())",
        (qid, LANG, text_hash(text), MODEL["id"], PROMPT_VERSION, len(kept), scale) + scores)
    english = LANG == "en"
    if english and scale is not None:
        # One verdict per film: an English verdict removes a French one.
        ids = [label_ids[c] for c in SCALE if c in label_ids]
        cursor.execute(f"DELETE FROM T_WC_T2S_MOVIE_RECEPTION_LABEL WHERE ID_WIKIDATA = %s AND LANG <> 'en' "
                       f"AND ID_RECEPTION_LABEL IN ({', '.join(['%s'] * len(ids))})", (qid, *ids))
    verdict_taken = not english and scale is not None and has_verdict(cursor, label_ids, qid)
    for code, lab in kept.items():
        if code in SCALE and verdict_taken:
            continue
        values = (qid, label_ids[code], lab["detail"][:500] or None, lab["quote"], LANG)
        if english:
            # An English label takes over the row French gave first (rowcount 2), with its countries.
            cursor.execute(
                "INSERT INTO T_WC_T2S_MOVIE_RECEPTION_LABEL (ID_WIKIDATA, ID_RECEPTION_LABEL, DETAIL, EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED) "
                "VALUES (%s, %s, %s, %s, %s, 0, CURDATE(), NOW()) ON DUPLICATE KEY UPDATE DETAIL = VALUES(DETAIL), "
                "EVIDENCE = VALUES(EVIDENCE), LANG = VALUES(LANG), TIM_UPDATED = NOW()", values)
            if cursor.rowcount == 2:
                cursor.execute("DELETE FROM T_WC_T2S_MOVIE_RECEPTION_LABEL_COUNTRY WHERE ID_WIKIDATA = %s AND ID_RECEPTION_LABEL = %s",
                               (qid, label_ids[code]))
        else:
            cursor.execute(
                "INSERT IGNORE INTO T_WC_T2S_MOVIE_RECEPTION_LABEL (ID_WIKIDATA, ID_RECEPTION_LABEL, DETAIL, EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED) "
                "VALUES (%s, %s, %s, %s, %s, 0, CURDATE(), NOW())", values)
            if cursor.rowcount == 0:
                continue                    # English already states it: its countries stay English
        for country, scope in label_countries(code, lab).items():
            cursor.execute(
                "INSERT IGNORE INTO T_WC_T2S_MOVIE_RECEPTION_LABEL_COUNTRY (ID_WIKIDATA, ID_RECEPTION_LABEL, COUNTRY_CODE, SCOPE, DELETED, DAT_CREAT, TIM_UPDATED) "
                "VALUES (%s, %s, %s, %s, 0, CURDATE(), NOW())",
                (qid, label_ids[code], country, scope))
    return dropped


def auto(dry_run=False, force=False, lang="en"):
    """Label the films whose text changed since they were last read, and write the tables.

    Returns the number of films written. Never raises for a missing key or a refused run: the
    snapshot ingest that calls it must end normally whatever happens here.
    """
    import citizenphil as cp
    set_lang(lang)
    if not dry_run and not os.getenv("ANTHROPIC_API_KEY"):
        print("reception labels: ANTHROPIC_API_KEY is not set, nothing done")
        return 0
    os.makedirs(WORKDIR, exist_ok=True)
    cursor = cp.f_getconnection().cursor()
    print(f"reception labels: language {LANG}")
    cursor.execute("SELECT LABEL_CODE, ID_RECEPTION_LABEL FROM T_WC_T2S_RECEPTION_LABEL")
    label_ids = {r["LABEL_CODE"]: r["ID_RECEPTION_LABEL"] for r in cursor.fetchall()}
    print(f"reception countries: {reception_countries.load_country_names(cursor)} country names read from T_WC_COUNTRY")
    cursor.execute("SELECT ID_WIKIDATA, TEXT_HASH FROM T_WC_T2S_MOVIE_RECEPTION WHERE LANG = %s", (LANG,))
    stored = {r["ID_WIKIDATA"]: r["TEXT_HASH"] for r in cursor.fetchall()}

    # A run that died while its batches were processing left them paid for: collect those first.
    pending = {}
    if os.path.exists(PENDING) and not dry_run:
        with open(PENDING, encoding="utf-8") as fh:
            pending = json.load(fh)

    seen, changed = set(), {}
    for qid, text in db_films(cursor):
        seen.add(qid)
        if text and stored.get(qid) != text_hash(text):
            changed[qid] = text
    gone = sorted(set(stored) - seen)
    print(f"reception labels: {len(seen)} films with a reception section, {len(stored)} already read, "
          f"{len(changed)} new or changed, {len(gone)} without such a section any more")
    if dry_run:
        return 0
    if not force and (len(changed) > AUTO_MAX_CHANGED or len(gone) > AUTO_MAX_GONE):
        print(f"reception labels: refused, above {AUTO_MAX_CHANGED} films to read or {AUTO_MAX_GONE} to clear; "
              "check with `python reception_labels.py auto --dry-run`, then run `auto --force`")
        return 0
    for qid in gone:
        delete_film(cursor, qid)
    cp.connectioncp.commit()

    c = pilot.client(None)
    texts = dict(pending.get("texts", {}))
    batch_ids = list(pending.get("batches", []))
    todo = [{"qid": qid, "text": text} for qid, text in changed.items() if qid not in texts]
    if todo:
        # Written before the batches are created and again after: a crash in between loses at
        # most the batches of this call, never the record of earlier ones.
        texts.update({f["qid"]: f["text"] for f in todo})
        batch_ids += create_batches(c, todo)
        with open(PENDING, "w", encoding="utf-8") as fh:
            json.dump({"batches": batch_ids, "texts": texts}, fh, ensure_ascii=False)

    written = dropped = tin = tout = 0
    failed = Counter()
    for batch_id in batch_ids:
        for rec in batch_results(c, batch_id):
            tin += rec.get("input_tokens", 0)
            tout += rec.get("output_tokens", 0)
            text = texts.get(rec["qid"])
            # A film edited again while its batch ran keeps its old rows: its hash still differs,
            # the next run reads it.
            if "answer" not in rec or text is None or changed.get(rec["qid"], text) != text:
                failed[rec.get("stop_reason") or rec["status"]] += 1
                continue
            dropped += write_film(cursor, label_ids, rec["qid"], text, rec["answer"])
            written += 1
            if written % 500 == 0:
                cp.connectioncp.commit()
        cp.connectioncp.commit()
    for statement in FINISH_SQL:
        cursor.execute(statement)
    cp.connectioncp.commit()
    if os.path.exists(PENDING):
        os.remove(PENDING)
    print(f"reception labels: {written} films written, {len(gone)} cleared, {dropped} labels dropped by the quote check, "
          f"not written {dict(failed)}; {tin:,} tokens in, {tout:,} out, ${cost(tin, tout):.2f}")
    return written


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("command", choices=["parse", "submit", "fetch", "sql", "auto"])
    ap.add_argument("arg", nargs="?", help="result file for parse, output file for sql")
    ap.add_argument("--limit", type=int, help="submit at most this many films")
    ap.add_argument("--lang", default="en", choices=["en", "fr"], help="language of the pages read (default en)")
    ap.add_argument("--dry-run", action="store_true", help="auto: count the films to read, send and write nothing")
    ap.add_argument("--force", action="store_true", help="auto: go above the limits on films to read or to clear")
    ap.add_argument("--env", default=os.path.join("..", "fastapi-text2sql", ".env"),
                    help="file holding ANTHROPIC_API_KEY when the environment does not (not used by auto)")
    args = ap.parse_args()
    set_lang(args.lang)
    if args.command == "parse":
        parse(args.arg)
    elif args.command == "submit":
        submit(args.env, args.limit)
    elif args.command == "fetch":
        fetch(args.env)
    elif args.command == "auto":
        auto(args.dry_run, args.force, args.lang)
    else:
        sql(args.arg or os.path.join("doc", "sql", "load-reception-labels.sql" if LANG == "en" else f"load-reception-labels-{LANG}.sql"))
