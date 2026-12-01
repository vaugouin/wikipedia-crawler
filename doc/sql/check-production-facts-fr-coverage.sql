-- Production facts on the French movie pages (WIKIPEDIA-CRAWLER-032, -033, French pass): which
-- section titles carry the production history, and how many films the English pass did not read.
-- Read-only. The English pass read the films whose English page has a section matching
-- 'production|development|filming|photography|reshoot|casting|pre-production|post-production'
-- (broadcasting excluded); the French pass reads only the others, so a film is never read twice.

-- 1. The most frequent French section titles of movie pages (order > 1), to choose the pattern.
SELECT LOWER(TITLE) AS TITLE, COUNT(*) AS N
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'fr' AND DISPLAY_ORDER > 1
GROUP BY LOWER(TITLE) ORDER BY N DESC LIMIT 120;

-- 2. French movie pages with a section of the chosen pattern, and those the English pass did not read.
CREATE TEMPORARY TABLE TMP_EN_READ (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_EN_READ
SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
  AND LOWER(TITLE) REGEXP 'production|development|filming|photography|reshoot|casting|pre-production|post-production'
  AND LOWER(TITLE) NOT REGEXP 'broadcasting';

SELECT COUNT(DISTINCT s.ID_WIKIDATA) AS FR_PAGES,
       COUNT(DISTINCT IF(e.ID_WIKIDATA IS NULL, s.ID_WIKIDATA, NULL)) AS FR_PAGES_NOT_READ_IN_EN,
       SUM(IF(e.ID_WIKIDATA IS NULL, LENGTH(LEFT(COALESCE(s.CONTENT_MD, s.CONTENT), 14000)), 0)) AS CHARS_NOT_READ_IN_EN
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s
LEFT JOIN TMP_EN_READ e ON e.ID_WIKIDATA = s.ID_WIKIDATA
WHERE COALESCE(s.DELETED, 0) = 0 AND s.ITEM_TYPE = 'movie' AND s.LANG = 'fr' AND s.DISPLAY_ORDER > 1
  AND LOWER(s.TITLE) REGEXP 'production|d[ée]veloppement|tournage|casting|distribution des r[ôo]les|choix des (acteurs|interpr[èe]tes)|gen[èe]se|pr[ée]-production|post-production|prises? de vues?|r[ée]alisation du film|conception'
  AND LOWER(s.TITLE) NOT REGEXP 'soci[ée]t[ée]s? de production|maisons? de production|fiche technique|distribution$';
