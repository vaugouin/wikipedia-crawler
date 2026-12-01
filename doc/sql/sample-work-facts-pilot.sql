-- Pilot of two more LLM extractions from the English movie pages: influence and homage between works
-- (WIKIPEDIA-CRAWLER-034) and versions and cuts (WIKIPEDIA-CRAWLER-035). Read-only (one temporary table).
-- About 200 films per family, drawn on a hash of the Qid among the pages that have a section of the
-- family (same title patterns as check-extraction-candidates-sections.sql, 2026-12-01: 5,392 pages
-- for influence, 14,579 for versions). For each film: the lead (cut at 3,000 characters) and the
-- sections of the family (cut at 14,000), as base64 pieces of 2,000 characters, as in
-- sample-production-facts-pilot.sql. The last query gives the links of the sampled influence pages
-- that point to a movie or a series we hold, to measure how many named works a link resolves.

CREATE TEMPORARY TABLE TMP_WORK_FILM (
  ID_WIKIDATA varchar(50) NOT NULL,
  FAM varchar(10) NOT NULL,
  PRIMARY KEY (ID_WIKIDATA, FAM)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO TMP_WORK_FILM
SELECT DISTINCT ID_WIKIDATA, 'I'
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
  AND LOWER(TITLE) REGEXP 'legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|cultural references'
  AND CRC32(ID_WIKIDATA) % 27 = 5;

INSERT IGNORE INTO TMP_WORK_FILM
SELECT DISTINCT ID_WIKIDATA, 'V'
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
  AND LOWER(TITLE) REGEXP 'version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|dvd|blu-?ray'
  AND LOWER(TITLE) NOT REGEXP 'version (fran|orig)|extended cast'
  AND CRC32(ID_WIKIDATA) % 73 = 5;

-- 1. Size of each sample.
SELECT FAM, COUNT(*) AS FILMS FROM TMP_WORK_FILM GROUP BY FAM;

-- 2. The text: lead and the sections of the family.
SELECT f.FAM AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM TMP_WORK_FILM f
JOIN (
    SELECT ID_WIKIDATA, DISPLAY_ORDER, TITLE, LOWER(TITLE) AS LT,
           REPLACE(TO_BASE64(LEFT(COALESCE(CONTENT_MD, CONTENT), IF(DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
    WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
      AND (DISPLAY_ORDER = 1
        OR LOWER(TITLE) REGEXP 'legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|cultural references|version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|dvd|blu-?ray')
) s ON s.ID_WIKIDATA = f.ID_WIKIDATA
   AND (s.DISPLAY_ORDER = 1
     OR (f.FAM = 'I' AND s.LT REGEXP 'legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|cultural references')
     OR (f.FAM = 'V' AND s.LT REGEXP 'version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|dvd|blu-?ray'
         AND s.LT NOT REGEXP 'version (fran|orig)|extended cast'))
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY f.FAM, Q, O, N;

-- 3. Links of the sampled influence pages to a movie or a series we hold: film, target Qid, anchor.
SELECT 'L' AS KIND, l.ID_WIKIDATA AS Q, l.TARGET_ID_WIKIDATA AS P,
       REPLACE(TO_BASE64(COALESCE(l.ANCHOR, l.TARGET_TITLE)), CHAR(10), '') AS A
FROM TMP_WORK_FILM f
JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK l ON l.ID_WIKIDATA = f.ID_WIKIDATA AND l.LANG = 'en'
WHERE f.FAM = 'I' AND COALESCE(l.DELETED, 0) = 0
  AND (EXISTS (SELECT 1 FROM T_WC_WIKIDATA_MOVIE m WHERE m.ID_WIKIDATA = l.TARGET_ID_WIKIDATA)
    OR EXISTS (SELECT 1 FROM T_WC_WIKIDATA_SERIE s WHERE s.ID_WIKIDATA = l.TARGET_ID_WIKIDATA))
GROUP BY l.ID_WIKIDATA, l.TARGET_ID_WIKIDATA, A
ORDER BY Q, P;
