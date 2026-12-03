"""Monthly rerun of the LLM extractions from Wikipedia pages, limited to the pages whose text changed.

Every extraction made by Claude Haiku 5.5 from the movie pages keeps, per film, task and language,
the SHA-256 of the exact text sent to the model (TEXT_HASH). Once a monthly snapshot is ingested
whole, this module rebuilds that text from T_WC_WIKIPEDIA_PAGE_LANG_SECTION for every page that
qualifies, compares the hashes, and reads again only the pages that are new or whose text changed.
An edit elsewhere on the page (plot, cast list, infobox of an English page for the tasks that strip
it, a section of another family) leaves the hash unchanged and costs nothing. A page that no longer
qualifies loses its rows of that task and language.

Tasks (the critical reception labels have their own loop, reception_labels.auto(), same principle):

    production  casting candidates and production events (production_facts_run.py, prompt v3);
                hashes in T_WC_T2S_MOVIE_PRODUCTION_READ
    influence   influence and homage between works (work_facts_run.py, family I)
    versions    versions of a film (work_facts_run.py, family V)
    songs       songs named in the music sections of movie and series pages (songs_run.py)
                hashes of these three in T_WC_T2S_WIKIPEDIA_LLM_READ (doc/sql/migration-wikipedia-llm-read.sql)

The text is rebuilt exactly as the export queries of the first runs built it
(doc/sql/export-production-facts-text-*.sql, export-work-facts-text-*.sql), so that their hashes
match: lead cut at 3,000 characters and family sections at 14,000, sections of the family chosen by
the same title patterns, a section without content left out, the text cut at 15,000 bytes (the ten
base64 pieces of 2,000 characters of the export), Markdown cleaned, the French lead without its
infobox table. French only covers the films whose English page has no section of the family: English
holds the facts of a film, French only adds films (same rule as the loads).

    python wikipedia_llm_auto.py --dry-run                # count, per task and language, send nothing
    python wikipedia_llm_auto.py                          # read the changed pages, write the tables
    python wikipedia_llm_auto.py --tasks versions --lang fr --force

`wikipedia_dump_ingest.py --auto` calls auto() after the reception labels. Above WIKIPEDIA_LLM_MAX_CHANGED
pages to read (default 3,000) or WIKIPEDIA_LLM_MAX_GONE to clear (default 1,000) for one task and
language, that pair is refused and nothing is sent for it: a change of the title patterns or of the
text builder would otherwise read everything again. Check with --dry-run, then --force.
It needs ANTHROPIC_API_KEY in the container's env file and does nothing without it.
"""

import argparse
import hashlib
import json
import os
import re
from collections import Counter

import production_facts_pilot as pp
import production_facts_run as pr
import songs_pilot as sp
import work_facts_pilot as wp
import work_facts_run as wr

WORKDIR = os.path.join("dumpdata", "wikipedia-llm-auto")
PENDING = os.path.join(WORKDIR, "auto-pending.json")
BATCH_SIZE = 5000
MAX_CHANGED = int(os.getenv("WIKIPEDIA_LLM_MAX_CHANGED") or 3000)
MAX_GONE = int(os.getenv("WIKIPEDIA_LLM_MAX_GONE") or 1000)
LEAD_CUT, SECTION_CUT, BYTE_CUT = 3000, 14000, 15000
# A page whose answer is cut by max_tokens (10,000 for Haiku, thinking included) is sent once more
# in the same run with this limit (Haiku 5.5 allows 128K). 35 of 9,624 pages were cut on 2026-12-02
# (songs pages with long track lists, production pages with long cast stories). If it is cut again,
# its hash is recorded with no rows (ROW_COUNT NULL), so it is not sent again every month until its
# text changes.
RETRY_MAX_TOKENS = 40000

# Title patterns of the export queries, applied to the lowercased title (MariaDB REGEXP on LOWER(TITLE)).
# "exclude" applies to every section of the family, "en_exclude" is the one the French pass used to
# decide that English holds a film (production and versions: the English exclude; influence: none).
PATTERNS = {
    ("production", "en"): ("production|development|filming|photography|reshoot|casting|pre-production|post-production",
                           "broadcasting"),
    ("production", "fr"): ("production|d[ée]veloppement|tournage|casting|attribution des r[ôo]les|distribution des r[ôo]les"
                           "|choix des (acteurs|interpr[èe]tes)|gen[èe]se|prises? de vues?|autour du film|anecdotes",
                           "soci[ée]t[ée]s? de production|maisons? de production|fiche technique|musique|bande originale|chanson"),
    ("influence", "en"): ("legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|cultural references",
                          None),
    ("influence", "fr"): ("post[ée]rit|h[ée]ritage|influence|hommage|r[ée]f[ée]rences? (à|a|aux|dans|culturelle)|clins? d|parodi"
                          "|culture populaire|allusion|inspiration|autour du film|anecdote",
                          "notes et|critique|lieux de tournage|produits d|bande originale|musique|chanson|r[ée]ception|box-office"),
    ("versions", "en"): ("version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|dvd|blu-?ray",
                         "version (fran|orig)|extended cast"),
    ("versions", "fr"): ("version longue|versions|version (courte|longue|int[ée]grale|restaur|censur|colori|alternative|du r[ée]alisateur"
                         "|director)|director|[ée]ditions? (en )?vid[ée]o|[ée]ditions? (dvd|blu)|vid[ée]ographie"
                         "|sorties? (en )?(vid[ée]o|dvd|blu)|^dvd|- dvd|blu-?ray|censure|restauration|colorisation|fin alternative"
                         "|montage (alternatif|du r[ée]alisateur)",
                         "version.? fran|jeu vid|distribution"),
}
SONGS = "soundtrack|music|songs?|musique|bande originale|bande.son|chansons?"
PATTERNS[("songs", "en")] = PATTERNS[("songs", "fr")] = (SONGS, None)
TASKS = ["production", "influence", "versions", "songs"]
FAMILY = {"influence": "I", "versions": "V"}
# Songs are read on movie and series pages, the other tasks on movie pages. The family letter of a
# songs page follows songs_pilot.py: M English movie, S English series, F French movie, T French series.
ITEM_TYPES = {"production": ("movie",), "influence": ("movie",), "versions": ("movie",), "songs": ("movie", "serie")}
SONG_FAMILY = {("en", "movie"): "M", ("en", "serie"): "S", ("fr", "movie"): "F", ("fr", "serie"): "T"}


def compiled(task, lang):
    inc, exc = PATTERNS[(task, lang)]
    return re.compile(inc), re.compile(exc) if exc else None


def in_family(title, task, lang):
    if title is None:
        return False
    inc, exc = compiled(task, lang)
    t = title.lower()
    return bool(inc.search(t)) and not (exc and exc.search(t))


def section_text(content, lead, lang):
    """One section as the export and the parse of the first runs gave it, or None when the export
    gave no row for it (NULL or empty content)."""
    if not content:
        return None
    raw = content[:LEAD_CUT if lead else SECTION_CUT].encode("utf-8")[:BYTE_CUT].decode("utf-8", "replace")
    text = pp.clean(raw)
    if lead and lang == "fr":
        text = pr.strip_infobox_fr(text)
    return text


def build_film(qid, rows, task, lang, item_type="movie"):
    """rows: (DISPLAY_ORDER, TITLE, content cut in SQL) of one page; returns the film dict the runs
    used ({"qid", "sections"}), or None when no section of the family has content."""
    secs = []
    for order, title, content in sorted(rows, key=lambda r: r[0]):
        lead = order == 1
        if not lead and not in_family(title, task, lang):
            continue
        text = section_text(content, lead, lang)
        if text is not None:
            secs.append({"order": order, "title": title or "", "text": text})
    if not any(s["order"] != 1 for s in secs):
        return None
    film = {"qid": qid, "sections": secs}
    if task in FAMILY:
        film["fam"] = FAMILY[task]
    elif task == "songs":
        film["fam"] = SONG_FAMILY[(lang, item_type)]
    return film


def text_hash(film):
    return hashlib.sha256(pp.film_text(film).encode("utf-8")).hexdigest()


# --- reading the pages -------------------------------------------------------------------------

def titles(cursor, lang, prefix, item_type):
    cursor.execute(
        "SELECT ID_WIKIDATA, DISPLAY_ORDER, TITLE FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION "
        "FORCE INDEX (UQ_ID_WIKIDATA_LANG_DISPLAY_ORDER) "
        "WHERE ID_WIKIDATA LIKE %s AND LANG = %s AND ITEM_TYPE = %s AND COALESCE(DELETED, 0) = 0",
        (f"Q{prefix}%", lang, item_type))
    pages = {}
    for r in cursor.fetchall():
        pages.setdefault(r["ID_WIKIDATA"], []).append((r["DISPLAY_ORDER"], r["TITLE"]))
    return pages


def contents(cursor, lang, wanted):
    """wanted: {qid: set of DISPLAY_ORDER}; returns {qid: [(order, title, content cut)]}."""
    out, qids = {}, sorted(wanted)
    for i in range(0, len(qids), 300):
        chunk = qids[i:i + 300]
        cursor.execute(
            "SELECT ID_WIKIDATA, DISPLAY_ORDER, TITLE, "
            f"LEFT(COALESCE(CONTENT_MD, CONTENT), IF(DISPLAY_ORDER = 1, {LEAD_CUT}, {SECTION_CUT})) AS C "
            "FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION WHERE LANG = %s AND COALESCE(DELETED, 0) = 0 AND ID_WIKIDATA IN ("
            + ", ".join(["%s"] * len(chunk)) + ")", [lang] + chunk)
        for r in cursor.fetchall():
            if r["DISPLAY_ORDER"] in wanted[r["ID_WIKIDATA"]]:
                out.setdefault(r["ID_WIKIDATA"], []).append((r["DISPLAY_ORDER"], r["TITLE"], r["C"]))
    return out


def scan(cursor, pairs, stored):
    """For every (task, lang) of pairs: the hash of every qualifying page, and the film of the pages
    whose hash differs from the stored one. English pages are walked first, even when only French is
    asked: they decide which works French skips."""
    english = {t: set() for t in TASKS}
    seen = {p: {} for p in pairs}
    changed = {p: {} for p in pairs}
    asked = sorted({t for t, _ in pairs})
    item_types = sorted({it for t in asked for it in ITEM_TYPES[t]})
    for lang in ("en", "fr"):
        mine = [t for t, l in pairs if l == lang]
        if not mine and lang == "fr":
            continue
        for item_type in item_types:
            tasks = [t for t in asked if item_type in ITEM_TYPES[t]]
            for prefix in range(10, 100):
                pages = titles(cursor, lang, prefix, item_type)
                wanted = {}
                for qid, secs in pages.items():
                    for task in tasks:
                        fam = [o for o, title in secs if in_family(title, task, lang)]
                        if lang == "en" and fam:
                            english[task].add(qid)
                        if task not in mine or not [o for o in fam if o != 1]:
                            continue
                        if lang == "fr" and qid in english[task]:
                            continue
                        wanted.setdefault(qid, set()).update([1] + fam)
                for qid, rows in contents(cursor, lang, wanted).items():
                    for task in tasks:
                        if task not in mine or (lang == "fr" and qid in english[task]):
                            continue
                        film = build_film(qid, rows, task, lang, item_type)
                        if film is None:
                            continue
                        h = text_hash(film)
                        seen[(task, lang)][qid] = h
                        if stored[(task, lang)].get(qid) != h:
                            changed[(task, lang)][qid] = film
    return seen, changed


def stored_hashes(cursor, task, lang):
    if task == "production":
        cursor.execute("SELECT ID_WIKIDATA, TEXT_HASH FROM T_WC_T2S_MOVIE_PRODUCTION_READ WHERE LANG = %s", (lang,))
    else:
        cursor.execute("SELECT ID_WIKIDATA, TEXT_HASH FROM T_WC_T2S_WIKIPEDIA_LLM_READ WHERE TASK = %s AND LANG = %s", (task, lang))
    return {r["ID_WIKIDATA"]: r["TEXT_HASH"] for r in cursor.fetchall()}


# --- the model ---------------------------------------------------------------------------------

def request_params(task, lang, film, max_tokens=None):
    if task == "production":
        model, schema = pr.MODEL, pp.SCHEMA_V3
        system = pp.SYSTEM_V3 if lang == "en" else pp.SYSTEM_V3_FR
    elif task == "songs":
        model, schema, system = sp.HAIKU, sp.SCHEMA, sp.system_of(film["fam"])
    else:
        model, schema = wp.HAIKU, wp.SCHEMAS[film["fam"]]
        system = (wp.SYSTEMS if lang == "en" else wp.SYSTEMS_FR)[film["fam"]]
    return dict(model=model["id"], max_tokens=max_tokens or model["max_tokens"],
                system=[{"type": "text", "text": system, "cache_control": {"type": "ephemeral"}}],
                output_config={"effort": model["effort"], "format": {"type": "json_schema", "schema": schema}},
                messages=[{"role": "user", "content": pp.film_text(film)}])


def prompt_version(task, lang):
    if task == "production":
        return "v3" if lang == "en" else f"v3-{lang}"
    if task == "songs":
        return "2026-12-02" if lang == "en" else "2026-12-02-fr"
    return "2026-12-01" if lang == "en" else f"2026-12-02-{lang}"


def create_batches(c, todo, max_tokens=None):
    """todo: [(custom_id, task, lang, film)]; returns the batch ids."""
    from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
    from anthropic.types.messages.batch_create_params import Request
    ids = []
    for i in range(0, len(todo), BATCH_SIZE):
        chunk = todo[i:i + BATCH_SIZE]
        requests = [Request(custom_id=cid, params=MessageCreateParamsNonStreaming(**request_params(task, lang, film, max_tokens)))
                    for cid, task, lang, film in chunk]
        batch = c.messages.batches.create(requests=requests)
        print(f"wikipedia llm: batch {batch.id} created, {len(chunk)} pages", flush=True)
        ids.append(batch.id)
    return ids


# --- writing -----------------------------------------------------------------------------------

def year_or_none(v):
    return v if isinstance(v, int) and 1880 <= v <= 2100 else None


def delete_rows(cursor, task, lang, qid):
    if task == "production":
        for table in ("T_WC_T2S_MOVIE_CASTING_CANDIDATE", "T_WC_T2S_MOVIE_PRODUCTION_LABEL", "T_WC_T2S_MOVIE_PRODUCTION_READ"):
            cursor.execute(f"DELETE FROM {table} WHERE ID_WIKIDATA = %s AND LANG = %s", (qid, lang))
        return
    table = {"influence": "T_WC_T2S_WORK_INFLUENCE", "versions": "T_WC_T2S_MOVIE_VERSION", "songs": "T_WC_T2S_WIKIPEDIA_SONG"}[task]
    cursor.execute(f"DELETE FROM {table} WHERE ID_WIKIDATA = %s AND LANG = %s", (qid, lang))
    cursor.execute("DELETE FROM T_WC_T2S_WIKIPEDIA_LLM_READ WHERE TASK = %s AND ID_WIKIDATA = %s AND LANG = %s", (task, qid, lang))


def write_production(cursor, ids, lang, film, answer, h):
    """Same rows as production_facts_run.sql(): English takes a row over, French only adds."""
    qid = film["qid"]
    cast, events, dropped = pp.checked(film, answer)
    delete_rows(cursor, "production", lang, qid)
    cursor.execute("INSERT INTO T_WC_T2S_MOVIE_PRODUCTION_READ (ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_READ, "
                   "CANDIDATE_COUNT, LABEL_COUNT, DELETED, DAT_CREAT, TIM_UPDATED) VALUES (%s, %s, %s, %s, %s, NOW(), %s, %s, 0, CURDATE(), NOW())",
                   (qid, lang, h, pr.MODEL["id"], prompt_version("production", lang), len(cast), len(events)))
    for (_p, status), row in cast.items():
        if status not in ids["status"]:
            continue
        if lang != "en":
            cursor.execute("SELECT 1 FROM T_WC_T2S_MOVIE_CASTING_CANDIDATE WHERE ID_WIKIDATA = %s AND PERSON_NAME = %s AND LANG <> %s LIMIT 1",
                           (qid, row["person"][:200], lang))
            if cursor.fetchone():
                continue
        values = (qid, ids["status"][status], row["person"][:200], row["character"][:300] or None,
                  (row.get("taken_by") or "")[:200] or None, row["quote"], lang)
        cols = ("INTO T_WC_T2S_MOVIE_CASTING_CANDIDATE (ID_WIKIDATA, ID_CASTING_STATUS, PERSON_NAME, CHARACTER_NAME, TAKEN_BY_NAME, "
                "EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED) VALUES (%s, %s, %s, %s, %s, %s, %s, 0, CURDATE(), NOW())")
        if lang == "en":
            cursor.execute("INSERT " + cols + " ON DUPLICATE KEY UPDATE CHARACTER_NAME = VALUES(CHARACTER_NAME), "
                           "TAKEN_BY_NAME = VALUES(TAKEN_BY_NAME), EVIDENCE = VALUES(EVIDENCE), LANG = VALUES(LANG), TIM_UPDATED = NOW()", values)
        else:
            cursor.execute("INSERT IGNORE " + cols, values)
    for code, row in events.items():
        if code not in ids["label"]:
            continue
        values = (qid, ids["label"][code], row["detail"][:500] or None, row["quote"], lang)
        cols = ("INTO T_WC_T2S_MOVIE_PRODUCTION_LABEL (ID_WIKIDATA, ID_PRODUCTION_LABEL, DETAIL, EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED) "
                "VALUES (%s, %s, %s, %s, %s, 0, CURDATE(), NOW())")
        if lang == "en":
            cursor.execute("INSERT " + cols + " ON DUPLICATE KEY UPDATE DETAIL = VALUES(DETAIL), EVIDENCE = VALUES(EVIDENCE), "
                           "LANG = VALUES(LANG), TIM_UPDATED = NOW()", values)
        else:
            cursor.execute("INSERT IGNORE " + cols, values)
    return dropped


def write_work(cursor, ids, task, lang, film, answer, h):
    """Same rows as work_facts_run.sql(), for one family of one film."""
    qid = film["qid"]
    kept, dropped = wp.checked(film, answer)
    delete_rows(cursor, task, lang, qid)
    n, seen = 0, set()
    for x in kept:
        if task == "influence":
            k = (x["work"].strip().lower(), x["relation"])
            if k in seen or not x["work"].strip() or x["relation"] not in ids["relation"]:
                continue
            seen.add(k)
            cursor.execute("INSERT IGNORE INTO T_WC_T2S_WORK_INFLUENCE (ID_WIKIDATA, ID_INFLUENCE_RELATION, TARGET_TITLE, TARGET_YEAR, "
                           "TARGET_KIND, EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED) VALUES (%s, %s, %s, %s, %s, %s, %s, 0, CURDATE(), NOW())",
                           (qid, ids["relation"][x["relation"]], x["work"].strip()[:300], year_or_none(x["year"]), x["kind"], x["quote"], lang))
        else:
            if x["type"] not in ids["version"]:
                continue
            rt = x["runtime_minutes"] if isinstance(x["runtime_minutes"], int) and 1 <= x["runtime_minutes"] <= 2000 else None
            cursor.execute("INSERT INTO T_WC_T2S_MOVIE_VERSION (ID_WIKIDATA, ID_VERSION_TYPE, RUNTIME_MINUTES, VERSION_YEAR, DETAIL, "
                           "EVIDENCE, LANG, DELETED, DAT_CREAT, TIM_UPDATED) VALUES (%s, %s, %s, %s, %s, %s, %s, 0, CURDATE(), NOW())",
                           (qid, ids["version"][x["type"]], rt, year_or_none(x["year"]), x["detail"][:500] or None, x["quote"], lang))
        n += 1
    cursor.execute("INSERT INTO T_WC_T2S_WIKIPEDIA_LLM_READ (TASK, ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_READ, "
                   "ROW_COUNT, DELETED, DAT_CREAT, TIM_UPDATED) VALUES (%s, %s, %s, %s, %s, %s, NOW(), %s, 0, CURDATE(), NOW())",
                   (task, qid, lang, h, wp.HAIKU["id"], prompt_version(task, lang), n))
    return dropped


def write_songs(cursor, lang, film, answer, h):
    """Same rows as songs_run.sql(): one row per song title of the work; English takes a title over,
    French only adds titles."""
    qid = film["qid"]
    kept, dropped = sp.checked(film, answer)
    delete_rows(cursor, "songs", lang, qid)
    for r in kept:
        values = (qid, sp.FAMILY_KIND[film["fam"]], r["title"].strip()[:300], r["performer"].strip()[:300] or None,
                  year_or_none(r["year"]), r["usage"], r["quote"], lang)
        cols = ("INTO T_WC_T2S_WIKIPEDIA_SONG (ID_WIKIDATA, ITEM_TYPE, SONG_TITLE, PERFORMER, SONG_YEAR, USAGE_CODE, EVIDENCE, LANG, "
                "DELETED, DAT_CREAT, TIM_UPDATED) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 0, CURDATE(), NOW())")
        if lang == "en":
            cursor.execute("INSERT " + cols + " ON DUPLICATE KEY UPDATE PERFORMER = VALUES(PERFORMER), SONG_YEAR = VALUES(SONG_YEAR), "
                           "USAGE_CODE = VALUES(USAGE_CODE), EVIDENCE = VALUES(EVIDENCE), LANG = VALUES(LANG), TIM_UPDATED = NOW()", values)
        else:
            cursor.execute("INSERT IGNORE " + cols, values)
    cursor.execute("INSERT INTO T_WC_T2S_WIKIPEDIA_LLM_READ (TASK, ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_READ, "
                   "ROW_COUNT, DELETED, DAT_CREAT, TIM_UPDATED) VALUES (%s, %s, %s, %s, %s, %s, NOW(), %s, 0, CURDATE(), NOW())",
                   ("songs", qid, lang, h, sp.HAIKU["id"], prompt_version("songs", lang), len(kept)))
    return dropped


def mark_cut(cursor, task, lang, film, h):
    """Record the hash of a page whose answer was cut twice, with no count: its rows (if any, from
    an older text) stay, and it is read again only when its text changes."""
    qid = film["qid"]
    if task == "production":
        cursor.execute("DELETE FROM T_WC_T2S_MOVIE_PRODUCTION_READ WHERE ID_WIKIDATA = %s AND LANG = %s", (qid, lang))
        cursor.execute("INSERT INTO T_WC_T2S_MOVIE_PRODUCTION_READ (ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_READ, "
                       "CANDIDATE_COUNT, LABEL_COUNT, DELETED, DAT_CREAT, TIM_UPDATED) VALUES (%s, %s, %s, %s, %s, NOW(), NULL, NULL, 0, CURDATE(), NOW())",
                       (qid, lang, h, pr.MODEL["id"], prompt_version("production", lang)))
        return
    model = sp.HAIKU if task == "songs" else wp.HAIKU
    cursor.execute("DELETE FROM T_WC_T2S_WIKIPEDIA_LLM_READ WHERE TASK = %s AND ID_WIKIDATA = %s AND LANG = %s", (task, qid, lang))
    cursor.execute("INSERT INTO T_WC_T2S_WIKIPEDIA_LLM_READ (TASK, ID_WIKIDATA, LANG, TEXT_HASH, MODEL, PROMPT_VERSION, TIM_READ, "
                   "ROW_COUNT, DELETED, DAT_CREAT, TIM_UPDATED) VALUES (%s, %s, %s, %s, %s, %s, NOW(), NULL, 0, CURDATE(), NOW())",
                   (task, qid, lang, h, model["id"], prompt_version(task, lang)))


def code_ids(cursor):
    ids = {}
    for key, sql in (("status", "SELECT STATUS_CODE AS C, ID_CASTING_STATUS AS I FROM T_WC_T2S_CASTING_STATUS"),
                     ("label", "SELECT LABEL_CODE AS C, ID_PRODUCTION_LABEL AS I FROM T_WC_T2S_PRODUCTION_LABEL"),
                     ("relation", "SELECT RELATION_CODE AS C, ID_INFLUENCE_RELATION AS I FROM T_WC_T2S_INFLUENCE_RELATION"),
                     ("version", "SELECT TYPE_CODE AS C, ID_VERSION_TYPE AS I FROM T_WC_T2S_VERSION_TYPE")):
        cursor.execute(sql)
        ids[key] = {r["C"]: r["I"] for r in cursor.fetchall()}
    return ids


def statements(script):
    """The statements of a FINISH_SQL text, comment lines removed."""
    body = "\n".join(line for line in script.splitlines() if not line.lstrip().startswith("--"))
    return [s.strip() for s in body.split(";") if s.strip()]


def cost(tin, tout):
    return (tin * pr.MODEL["price"][0] + tout * pr.MODEL["price"][1]) / 1e6 / 2


def auto(dry_run=False, force=False, langs=("en", "fr"), tasks=TASKS):
    """Read again the changed pages of every task and language, write the tables. Returns the
    number of pages written. Never raises for a missing key or a refused pair: the snapshot ingest
    that calls it must end normally whatever happens here."""
    import citizenphil as cp
    import reception_labels as rl
    if not dry_run and not os.getenv("ANTHROPIC_API_KEY"):
        print("wikipedia llm: ANTHROPIC_API_KEY is not set, nothing done")
        return 0
    os.makedirs(WORKDIR, exist_ok=True)
    cursor = cp.f_getconnection().cursor()
    pairs = [(t, l) for l in ("en", "fr") if l in langs for t in tasks]
    stored = {p: stored_hashes(cursor, *p) for p in pairs}
    seen, changed = scan(cursor, pairs, stored)

    pending = {}
    if os.path.exists(PENDING) and not dry_run:
        with open(PENDING, encoding="utf-8") as fh:
            pending = json.load(fh)
    todo, gone_all = [], []
    for p in pairs:
        gone = sorted(set(stored[p]) - set(seen[p]))
        print(f"wikipedia llm: {p[0]} {p[1]}: {len(seen[p])} pages qualify, {len(stored[p])} already read, "
              f"{len(changed[p])} new or changed, {len(gone)} no longer qualify")
        if dry_run:
            continue
        if not force and (len(changed[p]) > MAX_CHANGED or len(gone) > MAX_GONE):
            print(f"wikipedia llm: {p[0]} {p[1]} refused, above {MAX_CHANGED} pages to read or {MAX_GONE} to clear; "
                  f"check with --dry-run, then run with --force --tasks {p[0]} --lang {p[1]}")
            changed[p] = {}
            continue
        gone_all += [(p, qid) for qid in gone]
        todo += [(f"{p[0]}-{p[1]}-{qid}", p[0], p[1], film) for qid, film in changed[p].items()]
    if dry_run:
        return 0
    for (task, lang), qid in gone_all:
        delete_rows(cursor, task, lang, qid)
    cp.connectioncp.commit()

    c = pp.client(None)
    films = dict(pending.get("films", {}))
    batch_ids = list(pending.get("batches", []))
    new = [t for t in todo if t[0] not in films]
    if new:
        # Recorded before the batches are created and again after: a run that dies while they
        # process leaves them paid for, the next run collects them first.
        films.update({cid: {"task": task, "lang": lang, "film": film} for cid, task, lang, film in new})
        batch_ids += create_batches(c, new)
        with open(PENDING, "w", encoding="utf-8") as fh:
            json.dump({"batches": batch_ids, "films": films}, fh, ensure_ascii=False)

    ids = code_ids(cursor)
    written, dropped, tin, tout, failed = Counter(), 0, 0, 0, Counter()

    def collect(batch_ids, last_try):
        """Write the answers of these batches; returns the custom ids cut by max_tokens (recorded
        as cut, with mark_cut, when this was the last try)."""
        nonlocal dropped, tin, tout
        cut = []
        for batch_id in batch_ids:
            for rec in rl.batch_results(c, batch_id):
                tin += rec.get("input_tokens", 0)
                tout += rec.get("output_tokens", 0)
                item = films.get(rec["qid"])
                if not item:
                    failed[rec.get("stop_reason") or rec["status"]] += 1
                    continue
                task, lang, film = item["task"], item["lang"], item["film"]
                fresh = changed.get((task, lang), {}).get(film["qid"])
                # A page edited again while its batch ran keeps its old rows: its hash still differs,
                # the next run reads it.
                if fresh is not None and text_hash(fresh) != text_hash(film):
                    failed["edited meanwhile"] += 1
                    continue
                h = text_hash(film)
                if "answer" not in rec:
                    reason = rec.get("stop_reason") or rec["status"]
                    if reason == "max_tokens" and not last_try:
                        cut.append(rec["qid"])
                    else:
                        failed[reason] += 1
                        if reason == "max_tokens":
                            mark_cut(cursor, task, lang, film, h)
                    continue
                if task == "production":
                    dropped += write_production(cursor, ids, lang, film, rec["answer"], h)
                elif task == "songs":
                    dropped += write_songs(cursor, lang, film, rec["answer"], h)
                else:
                    dropped += write_work(cursor, ids, task, lang, film, rec["answer"], h)
                written[(task, lang)] += 1
                if sum(written.values()) % 500 == 0:
                    cp.connectioncp.commit()
            cp.connectioncp.commit()
        return cut

    cut = collect(batch_ids, last_try=False)
    retry_ids = list(pending.get("retry", []))
    if cut and not retry_ids:
        print(f"wikipedia llm: {len(cut)} answers cut by max_tokens, sent again with max_tokens {RETRY_MAX_TOKENS}", flush=True)
        retry_ids = create_batches(c, [(cid, films[cid]["task"], films[cid]["lang"], films[cid]["film"]) for cid in cut],
                                   RETRY_MAX_TOKENS)
        with open(PENDING, "w", encoding="utf-8") as fh:
            json.dump({"batches": batch_ids, "films": films, "retry": retry_ids}, fh, ensure_ascii=False)
    if retry_ids:
        collect(retry_ids, last_try=True)
    done = {t for t, _ in written} | {t for (t, _), _ in gone_all}
    if "production" in done:
        for s in statements(pr.FINISH_SQL):
            cursor.execute(s)
    if done & {"influence", "versions"}:
        for s in statements(wr.FINISH_SQL):
            cursor.execute(s)
    if "songs" in done:
        import songs_run
        for s in statements(songs_run.FINISH_SQL):
            cursor.execute(s)
    cp.connectioncp.commit()
    if os.path.exists(PENDING):
        os.remove(PENDING)
    print(f"wikipedia llm: written {dict((f'{t} {l}', n) for (t, l), n in written.items())}, {len(gone_all)} cleared, "
          f"{dropped} rows dropped by the quote check, not written {dict(failed)}; "
          f"{tin:,} tokens in, {tout:,} out, ${cost(tin, tout):.2f}")
    return sum(written.values())


# --- parity with the first runs ----------------------------------------------------------------

def parity(path):
    """Rebuild, from the result of doc/sql/check-wikipedia-llm-auto-parity.sql, the text of every
    sampled page and compare its hash with the text the first runs sent (their films files in
    dumpdata/). Every page must agree, both on whether it qualifies and on the hash."""
    import base64
    from collections import defaultdict
    row = re.compile(r"^\| ([EFX]) +\| (Q\d+) +\| +(\d+) \| +(\d+) \| ([A-Za-z0-9+/=]*) *\| ([A-Za-z0-9+/=]+) *\|$")
    secs = defaultdict(lambda: {"title": None, "pieces": {}})
    en_titles = defaultdict(list)
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            m = row.match(line.rstrip("\n"))
            if not m:
                continue
            kind, qid, order, n, title, piece = m.groups()
            title = base64.b64decode(title).decode("utf-8", "replace") if title else None
            if kind == "X":
                en_titles[qid].append(title)
                continue
            sec = secs[("en" if kind == "E" else "fr", qid, int(order))]
            sec["pieces"][int(n)] = piece
            if int(n) == 0:
                sec["title"] = title
    pages = defaultdict(list)
    for (lang, qid, order), sec in secs.items():
        content = base64.b64decode("".join(p for _, p in sorted(sec["pieces"].items()))).decode("utf-8")
        pages[(lang, qid)].append((order, sec["title"], content))
    local = {}
    for task, lang, fpath in (("production", "en", "production-run/films-en-movie.jsonl"),
                              ("production", "fr", "production-run-fr/films-fr-movie.jsonl"),
                              ("influence", "en", "work-run/films.jsonl"), ("versions", "en", "work-run/films.jsonl"),
                              ("influence", "fr", "work-run-fr/films.jsonl"), ("versions", "fr", "work-run-fr/films.jsonl")):
        with open(os.path.join("dumpdata", fpath), encoding="utf-8") as fh:
            for f in map(json.loads, fh):
                if task in FAMILY and f["fam"] != FAMILY[task]:
                    continue
                local[(task, lang, f["qid"])] = text_hash(f)
    stat, bad = Counter(), []
    for (lang, qid), rows in sorted(pages.items()):
        for task in ("production", "influence", "versions"):
            if lang == "fr" and any(in_family(t, task, "en") for t in en_titles[qid]):
                film = None
            else:
                film = build_film(qid, rows, task, lang)
            mine = text_hash(film) if film else None
            theirs = local.get((task, lang, qid))
            if mine is None and theirs is None:
                continue
            verdict = "same" if mine == theirs else "only module" if theirs is None else "only first run" if mine is None else "hash differs"
            stat[(task, lang, verdict)] += 1
            if verdict != "same":
                bad.append(f"{task} {lang} {qid}: {verdict}")
    for k in sorted(stat):
        print(" ".join(k[:2]), k[2], stat[k])
    print("\n".join(bad[:40]))


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--dry-run", action="store_true", help="count the pages to read, send and write nothing")
    ap.add_argument("--force", action="store_true", help="go above the limits on pages to read or to clear")
    ap.add_argument("--lang", choices=["en", "fr"], help="one language only (default both, English first)")
    ap.add_argument("--parity", metavar="RESULT", help="compare with the first runs (result of check-wikipedia-llm-auto-parity.sql), on the PC")
    ap.add_argument("--tasks", default=",".join(TASKS), help=f"comma-separated, among {','.join(TASKS)}")
    args = ap.parse_args()
    if args.parity:
        raise SystemExit(parity(args.parity))
    auto(args.dry_run, args.force, (args.lang,) if args.lang else ("en", "fr"), [t for t in args.tasks.split(",") if t])
