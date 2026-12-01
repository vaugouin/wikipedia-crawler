-- Production facts full run (WIKIPEDIA-CRAWLER-032 casting candidates, -033 production events):
-- the text of the English movie pages, chunk 2 of 4 (CRC32 of the Qid modulo 4 = 2), read by
-- production_facts_run.py and sent to Claude Haiku 5.5 with prompt v3.
-- Read-only. Same text as the pilot (sample-production-facts-pilot.sql): the lead (cut at 3,000
-- characters) and the sections of the production family (cut at 14,000), as base64 cut in pieces
-- of 2,000 characters, one row per piece. Pages without a production section are left out.
-- Run while the Wikipedia ingest may be rewriting pages: a page caught half-written gives a
-- shorter text; the per-film text hash of the load step lets the monthly rerun catch it.

SELECT 'A' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM (
        SELECT DISTINCT ID_WIKIDATA
        FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
        WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
          AND CRC32(ID_WIKIDATA) % 4 = 2
          AND LOWER(TITLE) REGEXP 'production|development|filming|photography|reshoot|casting|pre-production|post-production'
          AND LOWER(TITLE) NOT REGEXP 'broadcasting'
    ) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE COALESCE(p.DELETED, 0) = 0
      AND (p.DISPLAY_ORDER = 1
        OR LOWER(p.TITLE) REGEXP 'production|development|filming|photography|reshoot|casting|pre-production|post-production')
      AND LOWER(p.TITLE) NOT REGEXP 'broadcasting'
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;
