-- Awards and nominations stated in the awards sections (WIKIPEDIA-CRAWLER-037), full run: the text of
-- the French serie pages with an awards section, chunk 0 of 1 (CRC32 of the Qid modulo 1 = 0),
-- family T, for awards_run.py. Read-only (one temporary table, one scan of the section titles).
-- Same shape as sample-awards-pilot.sql: rows T are the lead (cut at 3,000 characters) and the awards
-- sections (cut at 30,000), base64 in pieces of 2,000 characters; rows LT are the links of those
-- sections that resolve to a Wikidata item (target title, title after redirect, item), from which the
-- category of a result is matched to an award we hold. Both languages are exported whole: unlike
-- the other tasks, a French page is read even when the English page has an awards section, because
-- the two pages of a work often list different festivals.

CREATE TEMPORARY TABLE TMP_SEC (
  ID_WIKIDATA varchar(50) NOT NULL,
  DISPLAY_ORDER int NOT NULL,
  PRIMARY KEY (ID_WIKIDATA, DISPLAY_ORDER)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO TMP_SEC
SELECT ID_WIKIDATA, DISPLAY_ORDER FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'serie' AND LANG = 'fr' AND DISPLAY_ORDER > 1
  AND CRC32(ID_WIKIDATA) % 1 = 0
  AND LOWER(TITLE) REGEXP 'distinction|r[ée]compense|nomination|(^| )prix|palmar[èe]s|s[ée]lections?$';

SELECT COUNT(DISTINCT ID_WIKIDATA) AS PAGES, COUNT(*) AS SECTIONS FROM TMP_SEC;

SELECT 'T' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 30000))), CHAR(10), '') AS B
    FROM (SELECT DISTINCT ID_WIKIDATA FROM TMP_SEC) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'fr'
    LEFT JOIN TMP_SEC t ON t.ID_WIKIDATA = p.ID_WIKIDATA AND t.DISPLAY_ORDER = p.DISPLAY_ORDER
    WHERE COALESCE(p.DELETED, 0) = 0 AND (p.DISPLAY_ORDER = 1 OR t.ID_WIKIDATA IS NOT NULL)
) s
JOIN (SELECT a.N + 10 * b.N AS N
      FROM (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
            UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a
      JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5) b) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'LT' AS K, x.ID_WIKIDATA AS Q,
       REPLACE(TO_BASE64(l.TARGET_TITLE), CHAR(10), '') AS TARGET,
       REPLACE(TO_BASE64(COALESCE(l.TARGET_FINAL_TITLE, '')), CHAR(10), '') AS FINAL,
       l.TARGET_ID_WIKIDATA AS ITEM
FROM TMP_SEC x
JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK l ON l.ID_WIKIDATA = x.ID_WIKIDATA AND l.LANG = 'fr' AND l.SECTION_DISPLAY_ORDER = x.DISPLAY_ORDER
WHERE l.TARGET_ID_WIKIDATA IS NOT NULL AND l.TARGET_ID_WIKIDATA <> '' AND COALESCE(l.DELETED, 0) = 0
GROUP BY x.ID_WIKIDATA, l.TARGET_TITLE, l.TARGET_FINAL_TITLE, l.TARGET_ID_WIKIDATA
ORDER BY Q;
