-- Songs named in the music sections (WIKIPEDIA-CRAWLER-036 step 2), full run, English pages: the text
-- of every English movie page (M, four statements by the hash of the Qid, each under the 600-second limit
-- of the agent account) and series page (S) with a music section, for songs_run.py. Read-only.
-- Same form as sample-songs-pilot.sql: the lead (cut at 3,000 characters) and the music sections (title
-- pattern 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?', cut at 14,000), base64 in pieces of 2,000 characters, one row per piece.
-- wikipedia_llm_auto.py rebuilds this same text from the database each month and reads again only the
-- pages whose text changed.

SELECT 'M' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM (
        SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
        WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en' AND DISPLAY_ORDER > 1
          AND CRC32(ID_WIKIDATA) % 4 = 0
          AND LOWER(TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?'
    ) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE COALESCE(p.DELETED, 0) = 0 AND (p.DISPLAY_ORDER = 1 OR LOWER(p.TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?')
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'M' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM (
        SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
        WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en' AND DISPLAY_ORDER > 1
          AND CRC32(ID_WIKIDATA) % 4 = 1
          AND LOWER(TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?'
    ) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE COALESCE(p.DELETED, 0) = 0 AND (p.DISPLAY_ORDER = 1 OR LOWER(p.TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?')
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'M' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM (
        SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
        WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en' AND DISPLAY_ORDER > 1
          AND CRC32(ID_WIKIDATA) % 4 = 2
          AND LOWER(TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?'
    ) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE COALESCE(p.DELETED, 0) = 0 AND (p.DISPLAY_ORDER = 1 OR LOWER(p.TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?')
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'M' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM (
        SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
        WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en' AND DISPLAY_ORDER > 1
          AND CRC32(ID_WIKIDATA) % 4 = 3
          AND LOWER(TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?'
    ) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE COALESCE(p.DELETED, 0) = 0 AND (p.DISPLAY_ORDER = 1 OR LOWER(p.TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?')
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'S' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM (
        SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
        WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'serie' AND LANG = 'en' AND DISPLAY_ORDER > 1
          AND LOWER(TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?'
    ) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE COALESCE(p.DELETED, 0) = 0 AND (p.DISPLAY_ORDER = 1 OR LOWER(p.TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?')
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;
