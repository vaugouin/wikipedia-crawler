-- Census of every Wikipedia section title held for movie, series and person pages, English and
-- French. Read-only (one temporary table, one scan of T_WC_WIKIPEDIA_PAGE_LANG_SECTION that reads
-- no section text).
--
-- Why: the LLM extractions done so far (reception, production, influence, versions, songs) each
-- sized their own family of titles. Nothing lists ALL titles, so nothing says which sections hold
-- facts that no structured table carries yet (awards, box office, release, filming places...).
-- This census is the base of that map: for each kind of page and language, how many pages carry
-- each title.
--
-- Titles are composite: an H3 section is stored as "Parent - Child" (e.g. "Reception - Accolades").
-- ROOT is the part before the first " - ", LEAF the part after the last one; a plain H2 title is
-- its own root and leaf. Titles are lower-cased, and the unicode_ci collation groups accented and
-- unaccented spellings together.

CREATE TEMPORARY TABLE TMP_SECTION_TITLE (
  ITEM_TYPE varchar(20) NOT NULL,
  LANG varchar(10) NOT NULL,
  ID_WIKIDATA varchar(50) NOT NULL,
  ROOT varchar(300) DEFAULT NULL,
  LEAF varchar(300) DEFAULT NULL,
  IS_CHILD tinyint NOT NULL,
  KEY (ITEM_TYPE, LANG, LEAF),
  KEY (ITEM_TYPE, LANG, ROOT)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO TMP_SECTION_TITLE
SELECT ITEM_TYPE, LANG, ID_WIKIDATA,
       SUBSTRING_INDEX(LOWER(TITLE), ' - ', 1),
       SUBSTRING_INDEX(LOWER(TITLE), ' - ', -1),
       LOCATE(' - ', TITLE) > 0
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE IN ('movie', 'serie', 'person') AND LANG IN ('en', 'fr')
  AND DISPLAY_ORDER > 1 AND TITLE IS NOT NULL;

-- 1. Totals: sections and pages per kind of page and language.
SELECT ITEM_TYPE, LANG, COUNT(*) AS SECTIONS, COUNT(DISTINCT ID_WIKIDATA) AS PAGES, COUNT(DISTINCT LEAF) AS DISTINCT_LEAVES
FROM TMP_SECTION_TITLE
GROUP BY ITEM_TYPE, LANG ORDER BY ITEM_TYPE, LANG;

-- 2. Leaf titles carried by at least 25 pages (15 for series).
SELECT 'LEAF' AS K, ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA) AS PAGES, COUNT(*) AS SECTIONS, SUM(IS_CHILD) AS AS_CHILD, LEAF AS TITLE
FROM TMP_SECTION_TITLE
GROUP BY ITEM_TYPE, LANG, LEAF
HAVING PAGES >= IF(ITEM_TYPE = 'serie', 15, 25)
ORDER BY ITEM_TYPE, LANG, PAGES DESC;

-- 3. Root titles carried by at least 25 pages (15 for series).
SELECT 'ROOT' AS K, ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA) AS PAGES, COUNT(*) AS SECTIONS, SUM(IS_CHILD) AS AS_CHILD, ROOT AS TITLE
FROM TMP_SECTION_TITLE
GROUP BY ITEM_TYPE, LANG, ROOT
HAVING PAGES >= IF(ITEM_TYPE = 'serie', 15, 25)
ORDER BY ITEM_TYPE, LANG, PAGES DESC;
