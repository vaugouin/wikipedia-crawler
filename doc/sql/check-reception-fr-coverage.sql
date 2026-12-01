-- What a French pass of the reception labels would add (WIKIPEDIA-CRAWLER-030 read English only).
-- Read-only (one temporary table). Counts the French movie pages that have a reception-type
-- section, how many of their films the English pass already read (a row in
-- T_WC_T2S_MOVIE_RECEPTION with LANG 'en'), how many of those got no label from English, and how
-- many have no English page at all; then the characters of text a French run would send, and the
-- most frequent French titles, to check the pattern.

CREATE TEMPORARY TABLE TMP_FR_RECEPTION (
  ID_WIKIDATA varchar(50) NOT NULL,
  SECTIONS int NOT NULL,
  CHARS int NOT NULL,
  PRIMARY KEY (ID_WIKIDATA)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO TMP_FR_RECEPTION
SELECT ID_WIKIDATA, COUNT(*), SUM(CHAR_LENGTH(COALESCE(CONTENT_MD, CONTENT)))
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'fr' AND DISPLAY_ORDER <> 1
  AND LOWER(TITLE) REGEXP 'accueil|critique|box-office|box office|r[ée]ception|post[ée]rit[ée]|h[ée]ritage|controverse|pol[ée]mique|censure|interdiction|exploitation|succ[eè]s|culte'
  AND LOWER(TITLE) NOT REGEXP 'notes et r[ée]f[ée]rences|bibliographie|liens externes'
GROUP BY ID_WIKIDATA;

-- 1. French pages with a reception section, by what the English pass knows of the film.
SELECT
  COUNT(*) AS FR_PAGES_WITH_RECEPTION,
  SUM(r.ID_WIKIDATA IS NOT NULL) AS READ_IN_ENGLISH,
  SUM(r.ID_WIKIDATA IS NOT NULL AND r.LABEL_COUNT = 0) AS READ_IN_ENGLISH_NO_LABEL,
  SUM(r.ID_WIKIDATA IS NULL AND en.ID_WIKIDATA IS NOT NULL) AS ENGLISH_PAGE_NOT_READ,
  SUM(en.ID_WIKIDATA IS NULL) AS NO_ENGLISH_PAGE,
  SUM(f.CHARS) AS TOTAL_CHARS,
  ROUND(AVG(f.CHARS)) AS CHARS_PER_PAGE
FROM TMP_FR_RECEPTION f
LEFT JOIN T_WC_T2S_MOVIE_RECEPTION r ON r.ID_WIKIDATA = f.ID_WIKIDATA AND r.LANG = 'en'
LEFT JOIN T_WC_WIKIPEDIA_PAGE_LANG en ON en.ID_WIKIDATA = f.ID_WIKIDATA AND en.LANG = 'en'
  AND en.PAGE_EXISTS = 1 AND COALESCE(en.DELETED, 0) = 0;

-- 2. The same films by production country of the film (top 15), to see where French adds most.
SELECT pc.COUNTRY_CODE, COUNT(*) AS FR_PAGES, SUM(r.ID_WIKIDATA IS NULL) AS NOT_READ_IN_ENGLISH
FROM TMP_FR_RECEPTION f
JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = f.ID_WIKIDATA
JOIN T_WC_T2S_MOVIE_PRODUCTION_COUNTRY pc ON pc.ID_MOVIE = m.ID_MOVIE
LEFT JOIN T_WC_T2S_MOVIE_RECEPTION r ON r.ID_WIKIDATA = f.ID_WIKIDATA AND r.LANG = 'en'
GROUP BY pc.COUNTRY_CODE
ORDER BY FR_PAGES DESC
LIMIT 15;

-- 3. The 30 most frequent French section titles caught by the pattern.
SELECT LOWER(TITLE) AS TITLE, COUNT(*) AS N
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'fr' AND DISPLAY_ORDER <> 1
  AND LOWER(TITLE) REGEXP 'accueil|critique|box-office|box office|r[ée]ception|post[ée]rit[ée]|h[ée]ritage|controverse|pol[ée]mique|censure|interdiction|exploitation|succ[eè]s|culte'
  AND LOWER(TITLE) NOT REGEXP 'notes et r[ée]f[ée]rences|bibliographie|liens externes'
GROUP BY LOWER(TITLE)
ORDER BY N DESC
LIMIT 30;
