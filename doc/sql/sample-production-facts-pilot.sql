-- Production facts pilot (WIKIPEDIA-CRAWLER-032 casting candidates, -033 production events):
-- the text of about 600 English movie pages, for a first extraction run with Claude Haiku 5.5
-- (reference: Claude Sonnet 5.5). Read-only (one temporary table).
-- For each sampled film: the lead (DISPLAY_ORDER = 1) and the sections of the production
-- family (same title pattern as check-extraction-candidates-sections.sql: production,
-- development, filming, casting...).
--
-- The text travels as base64 cut in pieces of 2,000 characters (one row per piece, N numbers
-- the pieces of a section), as in sample-reception-labels-pilot.sql: the runner pads every row
-- of a table and breaks on newlines and pipes. A section is cut at 14,000 characters before
-- encoding, the lead at 3,000.
--
-- SAMPLE A: films drawn on a hash of their Qid among the 59,920 pages that have a production
--           section (1 in 120: about 500).
-- SAMPLE B: about 100 films with a dedicated casting section (1 in 50 of the 5,134), since
--           most casting stories in sample A sit inside a generic "Production" section.
-- SAMPLE C: every film whose section titles name a rare event (reshoots, accident, death,
--           troubled production, strike, firing), for the rare labels.
-- The last query gives the person links of the sampled sections (anchor text and person Qid),
-- to measure how many casting names a link resolves.

CREATE TEMPORARY TABLE TMP_PILOT_FILM (
  ID_WIKIDATA varchar(50) NOT NULL,
  SAMPLE char(1) NOT NULL,
  PRIMARY KEY (ID_WIKIDATA)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO TMP_PILOT_FILM
SELECT DISTINCT ID_WIKIDATA, 'C'
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
  AND LOWER(TITLE) REGEXP 'reshoot|re-shoot|accident|death|troubled|strike|firing|fired|replacement|shutdown|hiatus';

INSERT IGNORE INTO TMP_PILOT_FILM
SELECT DISTINCT ID_WIKIDATA, 'B'
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
  AND LOWER(TITLE) REGEXP 'casting' AND LOWER(TITLE) NOT REGEXP 'broadcasting'
  AND CRC32(ID_WIKIDATA) % 50 = 3;

INSERT IGNORE INTO TMP_PILOT_FILM
SELECT DISTINCT ID_WIKIDATA, 'A'
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
  AND LOWER(TITLE) REGEXP 'production|development|filming|photography|reshoot|casting'
  AND CRC32(ID_WIKIDATA) % 120 = 7;

-- 1. Size of each sample (C is capped by the parse step if it is large).
SELECT SAMPLE, COUNT(*) AS FILMS FROM TMP_PILOT_FILM GROUP BY SAMPLE ORDER BY SAMPLE;

-- 2. The text: lead and production sections of every sampled film.
SELECT f.SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM TMP_PILOT_FILM f
JOIN (
    SELECT ID_WIKIDATA, DISPLAY_ORDER, TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(CONTENT_MD, CONTENT), IF(DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
    WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
      AND (DISPLAY_ORDER = 1
        OR LOWER(TITLE) REGEXP 'production|development|filming|photography|reshoot|casting|pre-production|post-production')
      AND LOWER(TITLE) NOT REGEXP 'broadcasting'
) s ON s.ID_WIKIDATA = f.ID_WIKIDATA
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

-- 3. Person links of the sampled pages (any section): film, person Qid, anchor text, in base64.
SELECT 'L' AS KIND, l.ID_WIKIDATA AS Q, l.TARGET_ID_WIKIDATA AS P,
       REPLACE(TO_BASE64(COALESCE(l.ANCHOR, l.TARGET_TITLE)), CHAR(10), '') AS A
FROM TMP_PILOT_FILM f
JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK l ON l.ID_WIKIDATA = f.ID_WIKIDATA AND l.LANG = 'en'
JOIN T_WC_WIKIDATA_PERSON p ON p.ID_WIKIDATA = l.TARGET_ID_WIKIDATA
WHERE COALESCE(l.DELETED, 0) = 0
GROUP BY l.ID_WIKIDATA, l.TARGET_ID_WIKIDATA, A
ORDER BY Q, P;
