-- Influence (WIKIPEDIA-CRAWLER-034) and versions (-035), French pass: which section titles of the
-- French movie pages carry influences, homages, parodies and versions, and how many of those pages
-- the English pass did not read (its English page has no section of the family). Read-only.
-- Feeds the title patterns of export-work-facts-text-fr-movie.sql.

CREATE TEMPORARY TABLE TMP_EN_I (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_EN_I
SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
  AND LOWER(TITLE) REGEXP 'legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|cultural references';

CREATE TEMPORARY TABLE TMP_EN_V (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_EN_V
SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
  AND LOWER(TITLE) REGEXP 'version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|dvd|blu-?ray'
  AND LOWER(TITLE) NOT REGEXP 'version (fran|orig)|extended cast';

-- L1: candidate influence titles, French movie pages, with the share not read in English.
SELECT LOWER(s.TITLE) AS TITLE_FR, COUNT(DISTINCT s.ID_WIKIDATA) AS PAGES,
       COUNT(DISTINCT IF(e.ID_WIKIDATA IS NULL, s.ID_WIKIDATA, NULL)) AS NOT_READ_EN
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s LEFT JOIN TMP_EN_I e ON e.ID_WIKIDATA = s.ID_WIKIDATA
WHERE COALESCE(s.DELETED, 0) = 0 AND s.ITEM_TYPE = 'movie' AND s.LANG = 'fr' AND s.DISPLAY_ORDER > 1
  AND LOWER(s.TITLE) REGEXP 'post[ée]rit|h[ée]ritage|influence|hommage|r[ée]f[ée]rence|clins? d|parodi|culture populaire|allusion|inspir|autour du film|anecdote|impact|remake|citation'
GROUP BY LOWER(s.TITLE) HAVING PAGES >= 15 ORDER BY PAGES DESC LIMIT 60;

-- L2: candidate version titles.
SELECT LOWER(s.TITLE) AS TITLE_FR, COUNT(DISTINCT s.ID_WIKIDATA) AS PAGES,
       COUNT(DISTINCT IF(e.ID_WIKIDATA IS NULL, s.ID_WIKIDATA, NULL)) AS NOT_READ_EN
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s LEFT JOIN TMP_EN_V e ON e.ID_WIKIDATA = s.ID_WIKIDATA
WHERE COALESCE(s.DELETED, 0) = 0 AND s.ITEM_TYPE = 'movie' AND s.LANG = 'fr' AND s.DISPLAY_ORDER > 1
  AND LOWER(s.TITLE) REGEXP 'version|montage|director|cut|vid[ée]o|dvd|blu|censur|restaur|colori|[ée]dition|sortie|diffusion|coupe|interdi'
GROUP BY LOWER(s.TITLE) HAVING PAGES >= 15 ORDER BY PAGES DESC LIMIT 60;
