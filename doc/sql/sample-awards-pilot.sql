-- Awards and nominations stated in the awards sections of movie and series pages, pilot sample for
-- awards_pilot.py: 150 English movie pages (M), 60 French movie pages (F), 50 English series pages
-- (S), drawn by a fixed hash among the pages that carry a section with one of the most frequent
-- awards titles (exact titles, so that the draw reads the TITLE index and scans nothing; the
-- sections sent are then chosen by pattern, as a full run would). Read-only.
--
-- Five kinds of rows, told apart by their first column:
--   M F S   the text: lead (cut at 3,000 characters) and awards sections (cut at 30,000), base64 in
--           pieces of 2,000 characters, as the other exports
--   LM LF LS the links of those awards sections that resolve to a Wikidata item (target title, title
--           after redirect, item): they turn the link of a category into the award we hold
--   AW NO   every award and nomination of T_WC_T2S_AWARD and T_WC_T2S_NOMINATION (id, item, names)
--   HMA HMN HSA HSN HPA  what the T2S tables hold today for the sampled works (wins and nominations
--           of the work, wins of a person for the work), to tell a new result from a known one

CREATE TEMPORARY TABLE TMP_PAGE (
  FAM char(1) NOT NULL,
  LANG varchar(10) NOT NULL,
  ID_WIKIDATA varchar(50) NOT NULL,
  PRIMARY KEY (FAM, ID_WIKIDATA)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO TMP_PAGE
SELECT 'M', 'en', ID_WIKIDATA FROM (
    SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
    WHERE TITLE IN ('Reception - Accolades', 'Accolades', 'Awards and nominations', 'Awards', 'Reception - Awards',
                    'Reception - Awards and nominations', 'Awards and honors', 'Awards and honours', 'Awards and recognition',
                    'Reception - Awards and honors', 'Release - Accolades', 'Reception - Awards and recognition', 'Nominations')
      AND COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
) x ORDER BY CRC32(CONCAT('awards-pilot-', ID_WIKIDATA)) LIMIT 150;

INSERT IGNORE INTO TMP_PAGE
SELECT 'F', 'fr', ID_WIKIDATA FROM (
    SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
    WHERE TITLE IN ('Distinctions', 'Distinctions - Récompenses', 'Distinctions - Nominations', 'Distinctions - Sélections',
                    'Récompenses', 'Récompenses et distinctions', 'Distinctions - Récompenses et nominations', 'Prix',
                    'Accueil - Distinctions', 'Nominations', 'Récompenses et nominations', 'Distinctions - Nominations et sélections')
      AND COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'fr'
) x ORDER BY CRC32(CONCAT('awards-pilot-', ID_WIKIDATA)) LIMIT 60;

INSERT IGNORE INTO TMP_PAGE
SELECT 'S', 'en', ID_WIKIDATA FROM (
    SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
    WHERE TITLE IN ('Reception - Accolades', 'Accolades', 'Awards and nominations', 'Awards', 'Reception - Awards',
                    'Reception - Awards and nominations', 'Awards and honors', 'Awards and honours', 'Awards and recognition',
                    'Reception - Awards and honors', 'Nominations')
      AND COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'serie' AND LANG = 'en'
) x ORDER BY CRC32(CONCAT('awards-pilot-', ID_WIKIDATA)) LIMIT 50;

-- The awards sections of the sampled pages (and their lead).
CREATE TEMPORARY TABLE TMP_SEC (
  FAM char(1) NOT NULL,
  LANG varchar(10) NOT NULL,
  ID_WIKIDATA varchar(50) NOT NULL,
  DISPLAY_ORDER int NOT NULL,
  PRIMARY KEY (FAM, ID_WIKIDATA, DISPLAY_ORDER)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO TMP_SEC
SELECT x.FAM, x.LANG, p.ID_WIKIDATA, p.DISPLAY_ORDER
FROM TMP_PAGE x
JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = x.LANG
WHERE COALESCE(p.DELETED, 0) = 0
  AND (p.DISPLAY_ORDER = 1
       OR (x.LANG = 'en' AND LOWER(p.TITLE) REGEXP 'accolade|award|nomination|honou?rs|prizes?|recognition')
       OR (x.LANG = 'fr' AND LOWER(p.TITLE) REGEXP 'distinction|r[ée]compense|nomination|prix|palmar[èe]s|s[ée]lection'));

SELECT FAM, COUNT(DISTINCT ID_WIKIDATA) AS PAGES, COUNT(*) AS SECTIONS FROM TMP_SEC GROUP BY FAM;

SELECT s.FAM AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT x.FAM, p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 30000))), CHAR(10), '') AS B
    FROM TMP_SEC x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = x.LANG AND p.DISPLAY_ORDER = x.DISPLAY_ORDER
) s
JOIN (SELECT a.N + 10 * b.N AS N
      FROM (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
            UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a
      JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5) b) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY SAMPLE, Q, O, N;

SELECT CONCAT('L', x.FAM) AS K, x.ID_WIKIDATA AS Q,
       REPLACE(TO_BASE64(l.TARGET_TITLE), CHAR(10), '') AS TARGET,
       REPLACE(TO_BASE64(COALESCE(l.TARGET_FINAL_TITLE, '')), CHAR(10), '') AS FINAL,
       l.TARGET_ID_WIKIDATA AS ITEM
FROM TMP_SEC x
JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK l ON l.ID_WIKIDATA = x.ID_WIKIDATA AND l.LANG = x.LANG AND l.SECTION_DISPLAY_ORDER = x.DISPLAY_ORDER
WHERE x.DISPLAY_ORDER > 1 AND l.TARGET_ID_WIKIDATA IS NOT NULL AND l.TARGET_ID_WIKIDATA <> '' AND COALESCE(l.DELETED, 0) = 0
GROUP BY x.FAM, x.ID_WIKIDATA, l.TARGET_TITLE, l.TARGET_FINAL_TITLE, l.TARGET_ID_WIKIDATA
ORDER BY K, Q;

SELECT 'AW' AS K, ID_AWARD AS ID, ID_WIKIDATA AS ITEM, REPLACE(TO_BASE64(COALESCE(AWARD_NAME, '')), CHAR(10), '') AS NAME,
       REPLACE(TO_BASE64(COALESCE(AWARD_NAME_FR, '')), CHAR(10), '') AS NAME_FR, COALESCE(ID_AWARD_PARENT, '') AS PARENT
FROM T_WC_T2S_AWARD WHERE COALESCE(DELETED, 0) = 0 AND ID_WIKIDATA LIKE 'Q%'
UNION ALL
SELECT 'NO', ID_NOMINATION, ID_WIKIDATA, REPLACE(TO_BASE64(COALESCE(NOMINATION_NAME, '')), CHAR(10), ''),
       REPLACE(TO_BASE64(COALESCE(NOMINATION_NAME_FR, '')), CHAR(10), ''), ''
FROM T_WC_T2S_NOMINATION WHERE COALESCE(DELETED, 0) = 0 AND ID_WIKIDATA LIKE 'Q%';

SELECT 'HMA' AS K, x.ID_WIKIDATA AS Q, a.ID_WIKIDATA AS ITEM, COALESCE(ma.AWARD_YEAR, '') AS Y
FROM (SELECT DISTINCT ID_WIKIDATA FROM TMP_PAGE WHERE FAM IN ('M', 'F')) x
JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = x.ID_WIKIDATA
JOIN T_WC_T2S_MOVIE_AWARD ma ON ma.ID_MOVIE = m.ID_MOVIE
JOIN T_WC_T2S_AWARD a ON a.ID_AWARD = ma.ID_AWARD
UNION ALL
SELECT 'HMN', x.ID_WIKIDATA, n.ID_WIKIDATA, ''
FROM (SELECT DISTINCT ID_WIKIDATA FROM TMP_PAGE WHERE FAM IN ('M', 'F')) x
JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = x.ID_WIKIDATA
JOIN T_WC_T2S_MOVIE_NOMINATION mn ON mn.ID_MOVIE = m.ID_MOVIE
JOIN T_WC_T2S_NOMINATION n ON n.ID_NOMINATION = mn.ID_NOMINATION
UNION ALL
SELECT 'HPA', x.ID_WIKIDATA, a.ID_WIKIDATA, COALESCE(pa.AWARD_YEAR, '')
FROM (SELECT DISTINCT ID_WIKIDATA FROM TMP_PAGE WHERE FAM IN ('M', 'F')) x
JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = x.ID_WIKIDATA
JOIN T_WC_T2S_PERSON_AWARD pa ON pa.ID_MOVIE_FOR = m.ID_MOVIE
JOIN T_WC_T2S_AWARD a ON a.ID_AWARD = pa.ID_AWARD
UNION ALL
SELECT 'HSA', x.ID_WIKIDATA, a.ID_WIKIDATA, COALESCE(sa.AWARD_YEAR, '')
FROM (SELECT DISTINCT ID_WIKIDATA FROM TMP_PAGE WHERE FAM = 'S') x
JOIN T_WC_T2S_SERIE s ON s.ID_WIKIDATA = x.ID_WIKIDATA
JOIN T_WC_T2S_SERIE_AWARD sa ON sa.ID_SERIE = s.ID_SERIE
JOIN T_WC_T2S_AWARD a ON a.ID_AWARD = sa.ID_AWARD
UNION ALL
SELECT 'HSN', x.ID_WIKIDATA, n.ID_WIKIDATA, ''
FROM (SELECT DISTINCT ID_WIKIDATA FROM TMP_PAGE WHERE FAM = 'S') x
JOIN T_WC_T2S_SERIE s ON s.ID_WIKIDATA = x.ID_WIKIDATA
JOIN T_WC_T2S_SERIE_NOMINATION sn ON sn.ID_SERIE = s.ID_SERIE
JOIN T_WC_T2S_NOMINATION n ON n.ID_NOMINATION = sn.ID_NOMINATION
UNION ALL
SELECT 'HPA', x.ID_WIKIDATA, a.ID_WIKIDATA, COALESCE(pa.AWARD_YEAR, '')
FROM (SELECT DISTINCT ID_WIKIDATA FROM TMP_PAGE WHERE FAM = 'S') x
JOIN T_WC_T2S_SERIE s ON s.ID_WIKIDATA = x.ID_WIKIDATA
JOIN T_WC_T2S_PERSON_AWARD pa ON pa.ID_SERIE_FOR = s.ID_SERIE
JOIN T_WC_T2S_AWARD a ON a.ID_AWARD = pa.ID_AWARD;
