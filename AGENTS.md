# AGENTS.md - Agent Guide for Wikipedia Crawler

## Canary

Start every reply with "Philippe,": no exceptions, including short replies and tool summaries.

Rules and traps for agents. Project overview, entity families, modules, data flow, resume mechanism, quick mode, parallel refresh, snapshot backfill, environment, Docker deployment, tests: @README.md (canonical). Reference DDL: `doc/sql/*.sql` (`T2S-tables.sql`, `TMDb-tables.sql`, `Wikidata-tables.sql`, `Wikipedia-tables.sql`), read-only unless the user asks for schema-doc edits; do not duplicate table definitions elsewhere.

Update `README.md` for user-facing behavior, configuration or deployment changes; update this file only when agent workflow or safety context changes.

---

## Related repositories (project ecosystem)

One stage of **Cinephile App** (GitHub `vaugouin`; siblings at `%USERPROFILE%/Code/<repo>` and `github.com/vaugouin/<repo>`, converging on a shared MariaDB with `T_WC_*` tables). Canonical roster and stage map: `%USERPROFILE%/Nestor/projets/t2s-backlog/topics/related-repositories.txt`.

**This repository's role:** acquisition. Fetches English and French Wikipedia article sections for Wikidata-linked movies, series, persons, items and the T2S entity families into `T_WC_WIKIPEDIA_*`, and extracts French «Fiche technique» film-format metadata. Consumed by `tmdb-movie-preprocess` and the Wikipedia sections of the web front `t2s-front` (formerly `tmdb-front`). It also writes the image columns of the V1 Wikidata tables (`WIKIPEDIA_*_PATH`).

**Adding an entity family** (last done for `sourcework`, process 224, WIKIPEDIA-CRAWLER-023) touches four places that must stay in sync: a `build_<family>_sql` in `wikipedia_queries.py` plus its `CONTENT_SQL_BUILDERS` key, a `CONTENT_CONFIG` entry in `wikipedia_page_writer.py` (same process id, image table/column, source table/id column), the import, resume server variable and `arrprocesses` entry in `wikipedia_crawler.py` (next free id, 2xx; appended last so the exclusion chain of earlier families is unchanged), and `arrquickprocessids`. A row filter the family applies to its own source table goes in `CONTENT_SOURCE_FILTERS` so `--no-exclusions` keeps it. Then update the README lists (entities table, process order, resume variables, quick-mode table). The lead image needs no downstream wiring: process 71 of `tmdb-movie-preprocess` copies `T_WC_WIKIPEDIA_PAGE_LANG.MAIN_IMAGE_URL` into the T2S tables it lists.

---

## Code conventions

- Legacy Hungarian notation: `str` strings, `lng` integers, `dbl` floats, `arr` lists/dicts, `int` boolean-like flags.
- Public functions use the `f_` prefix, private helpers `_`; Google-style docstrings on public functions.
- Keep Markdown, JSON and SQL UTF-8: the data is multilingual and any encoding rewrite introduces mojibake.
- Secrets come in at runtime (`--env-file`), never baked into the image.

## SQL Object Naming Conventions

- Uppercase snake case (except legacy TMDb genre columns `id`, `name`). Prefixes: `T_WC_*` persistent, `T_WC_T2S_*` Text2SQL read model, `T_WC_TMDB_*` TMDb, `T_WC_WIKIDATA_*` Wikidata (`STG_T_WC_WIKIDATA_*` staging), `T_WC_WIKIPEDIA_*` Wikipedia. Join tables `T_WC_T2S_{PARENT}_{CHILD}`.
- Keys: `ID_{ENTITY}`, `ID_ROW` for generic/join rows, or a table-specific surrogate; foreign keys reuse the referenced key name.
- Suffixes/prefixes: `DAT_*` dates, `TIM_*` timestamps, `IS_*` or legacy integer flags (`DELETED`), `DISPLAY_ORDER`, `*_COUNT`, `*_PATH`, `_FR` / `LANG` for languages, `*_NORM` / `*_KEY` for RapidFuzz columns.
- Index names are mixed legacy style; preserve it: `KEY COLUMN_NAME`, `IDX_*`, `UK_*`, `FK_*`, `ft_*`.

## Snapshot ingest: safety rules

`wikipedia_dump_ingest.py` / `run-if-new-snapshot.sh` (WIKIPEDIA-CRAWLER-024/025/026) are described in README § "Backfill from the Wikimedia Enterprise snapshots". Rules:
- **The continuous live crawl is disabled (1.1.37, 2026-11-15).** `wikipedia-crawler.sh` starts nothing and exits 0: it cost too much on the VPS and on the Wikimedia infrastructure. The only scheduled Wikipedia process is `run-if-new-snapshot.sh` (cron, daily check), which starts `wikipedia_dump_ingest.py --auto` when a monthly snapshot is out. Do not re-enable the live crawl, nor add a new scheduled job that calls the Wikipedia APIs, without Philippe's explicit request. `wikipedia-crawler-manual.sh` stays for on-demand refreshes of one Qid or one family.
- What the snapshot ingest does not do, now that nothing else does it: images (`MAIN_IMAGE_URL`, the `WIKIPEDIA_*_PATH` columns, image lists) are left as they are.
- **Never delete `dumpdata/INGEST_IN_PROGRESS` by hand during a run.**
- Each chunk runs in a forked child (1.1.11, after an OOM kill at 21 GB). Test changes to the chunk loop under Linux: Windows has no fork and runs chunks inline.
- **Removed pages (1.1.39, WIKIPEDIA-CRAWLER-029).** A page row is kept with `PAGE_EXISTS = 0` and its sections, links, references and images are deleted (`f_markpageremoved` in `wikipedia_page_writer.py`) when the parse API answers `missingtitle`, when `wbgetentities` positively shows the sitelink gone (`f_sitelinkremoved`: an item missing from the answer, deleted or redirected never counts), or when a whole snapshot lacks the Qid (`sweep_removed`, run by `--auto` after each language, by hand with `--sweep-removed LANG [--write]`). The sweep needs every chunk's title map newer than the snapshot, keeps pages read live after the snapshot, and refuses above `WME_SWEEP_MAX_SHARE` (default 2 %) of the live pages unless `--force-sweep`, and since 1.1.42 marks only the candidates whose sitelink Wikidata confirms gone (the snapshot misses some live articles: absence alone is never proof): never raise that share to get a refused sweep through without reading its sample of absent Qids first.
- **Never remove the disk guard** (`WME_INGEST_MIN_FREE_GB`, default 40): a full snapshot grows the database by tens of GB on the same filesystem, and on 2026-10-20 it filled the VPS disk and crashed MariaDB. Measure with `doc/sql/check-table-sizes.sql` before and after a batch.
- **Filming places, causes of death, awards of persons (1.1.122 to 1.1.126).** `section_facts_run.py <command> <awards|filming|death>` reads the sections exported by `doc/sql/export-section-facts-*.sql` (generated by `section_facts_sql.py`) with Claude Haiku 5.5 and writes `doc/sql/load-facts-<task>-N.sql` for the staging tables `T_WC_T2S_WIKIPEDIA_AWARD` (`ITEM_TYPE = 'person'`), `_PLACE` and `_DEATH`. A name is matched to an award by `by_name()` of `awards_pilot.py`, never to the prize of another body (`other_body()`). These three tasks are not yet in the monthly reread.
- **LLM extractions are reread by text hash (1.1.92).** `wikipedia_llm_auto.py` (called by `--auto` after `reception_labels.auto()`) rebuilds the text each task sent to Claude and compares its SHA-256 with `TEXT_HASH`. The builder copies the export queries of the first runs (`export-production-facts-text-*`, `export-work-facts-text-*`, `export-songs-text-*`): changing a title pattern, a cut or the cleaning on one side only makes every page look changed. Rerun the parity check (`doc/sql/check-wikipedia-llm-auto-parity.sql`, `--parity`) after any such change, and never raise `WIKIPEDIA_LLM_MAX_CHANGED` to get a refused pair through without a `--dry-run` first.

---

**Last Updated**: 2027-01-02
**Current Version**: 1.1.127 

## Backlog (Nestor second-brain)

Backlog for this repo: `C:\Users\vaugo\Nestor\projets\t2s-backlog\repos\wikipedia-crawler.md` (dashboard: `...\t2s-backlog\index.md`). Tasks are `WIKIPEDIA-CRAWLER-NNN`; consult it before implementing. Local paths on Philippe's PC only, they do not resolve on the VPS or cloud agents.

## SQL files live in `doc/sql/`

Stack-wide convention, set 2026-08-20. Every **read-only** `.sql` (audit, monitoring, export, reference DDL dump) lives in `doc/sql/`, never at the root nor in a `doc/queries/`. Two exceptions: a `.sql` **executed by code** stays where the code expects it (moving it breaks a run silently), and a `.sql` that **writes** (migration, seed, cleanup) stays with its procedure. Test: if running it twice by accident would change the database, it is not a `doc/sql/` file.
