-- How many Wikipedia pages the database holds, in English and in French.
-- A page is one (ID_WIKIDATA, LANG) pair: we count distinct Wikidata ids per
-- language, never rows of T_WC_WIKIPEDIA_PAGE_LANG_SECTION (one row per
-- section, so a section count would overstate the page count many times).
-- Read-only.

-- 1. Pages known to the crawler, by existence status.
SELECT LANG,
       COUNT(DISTINCT ID_WIKIDATA) AS QIDS_ALL,
       COUNT(DISTINCT CASE WHEN PAGE_EXISTS = 1 THEN ID_WIKIDATA END) AS QIDS_PAGE_EXISTS,
       COUNT(DISTINCT CASE WHEN PAGE_EXISTS = 1 AND (DELETED IS NULL OR DELETED = 0) THEN ID_WIKIDATA END) AS QIDS_PAGE_EXISTS_NOT_DELETED
FROM T_WC_WIKIPEDIA_PAGE_LANG
WHERE LANG IN ('en', 'fr')
GROUP BY LANG
ORDER BY LANG;

-- 2. Pages that actually carry content: at least one section stored.
--    Reads only the (ID_WIKIDATA, LANG, DISPLAY_ORDER) index, not CONTENT.
SELECT LANG,
       COUNT(DISTINCT ID_WIKIDATA) AS QIDS_WITH_SECTIONS,
       COUNT(*) AS SECTION_ROWS_FOR_REFERENCE
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE LANG IN ('en', 'fr')
GROUP BY LANG
ORDER BY LANG;

-- 3. Same, by item type (movie, person, series, ...), pages with sections.
SELECT ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA) AS QIDS_WITH_SECTIONS
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE LANG IN ('en', 'fr')
GROUP BY ITEM_TYPE, LANG
ORDER BY ITEM_TYPE, LANG;

-- 4. Qids with content in both languages, and in at least one.
SELECT SUM(N = 2) AS QIDS_EN_AND_FR,
       COUNT(*) AS QIDS_EN_OR_FR
FROM (
    SELECT ID_WIKIDATA, COUNT(DISTINCT LANG) AS N
    FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
    WHERE LANG IN ('en', 'fr')
    GROUP BY ID_WIKIDATA
) T;
