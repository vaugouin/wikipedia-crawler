-- Sizing the next LLM extractions from Wikipedia sections, after the reception labels.
-- Read-only (one temporary table). For movie and series pages, EN and FR, it counts the
-- sections whose title points to one of five families, the pages that carry one, and the
-- characters of text they hold (the input an extraction would send to the model):
--   casting     roles offered, declined, auditioned, actors replaced
--   production  production events: reshoots, director replaced, accident on set
--   influence   films that influenced the work, homages, references, legacy
--   versions    director's cut, extended or censored versions, home media
--   songs       soundtrack and music sections (songs used in the work)
-- Titles are lower-cased composite titles "Parent - Child" (H2 and H3 sections), so a pattern
-- matches the parent or the child. A section may fall in several families.
-- The last query lists the 25 most frequent titles of each family, to check the patterns.

CREATE TEMPORARY TABLE TMP_CANDIDATE_SECTION (
  FAM varchar(20) NOT NULL,
  ITEM_TYPE varchar(20) NOT NULL,
  LANG varchar(10) NOT NULL,
  ID_WIKIDATA varchar(50) NOT NULL,
  TITLE varchar(300) DEFAULT NULL,
  CHARS int DEFAULT NULL,
  KEY (FAM, ITEM_TYPE, LANG)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO TMP_CANDIDATE_SECTION
SELECT 'casting', ITEM_TYPE, LANG, ID_WIKIDATA, LOWER(TITLE), CHAR_LENGTH(COALESCE(CONTENT_MD, CONTENT))
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE IN ('movie', 'serie') AND LANG IN ('en', 'fr')
  AND LOWER(TITLE) NOT REGEXP 'broadcasting'
  AND LOWER(TITLE) REGEXP 'casting|distribution des r[oô]les|choix des (acteurs|interpr)|attribution des r[oô]les|recrutement des acteurs';

INSERT INTO TMP_CANDIDATE_SECTION
SELECT 'production', ITEM_TYPE, LANG, ID_WIKIDATA, LOWER(TITLE), CHAR_LENGTH(COALESCE(CONTENT_MD, CONTENT))
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE IN ('movie', 'serie') AND LANG IN ('en', 'fr')
  AND LOWER(TITLE) REGEXP 'production|development|filming|photography|reshoot|tournage|d[ée]veloppement|gen[eè]se|prises de vue';

INSERT INTO TMP_CANDIDATE_SECTION
SELECT 'influence', ITEM_TYPE, LANG, ID_WIKIDATA, LOWER(TITLE), CHAR_LENGTH(COALESCE(CONTENT_MD, CONTENT))
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE IN ('movie', 'serie') AND LANG IN ('en', 'fr')
  AND LOWER(TITLE) REGEXP 'legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|h[ée]ritage|post[ée]rit[ée]|hommage|culture populaire|cultural references|r[ée]f[ée]rences (à|a|aux|dans|culturelles)|clins? d';

INSERT INTO TMP_CANDIDATE_SECTION
SELECT 'versions', ITEM_TYPE, LANG, ID_WIKIDATA, LOWER(TITLE), CHAR_LENGTH(COALESCE(CONTENT_MD, CONTENT))
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE IN ('movie', 'serie') AND LANG IN ('en', 'fr')
  AND LOWER(TITLE) NOT REGEXP 'version (fran[cç]aise|originale|qu[ée]b[ée]coise)|extended cast'
  AND LOWER(TITLE) REGEXP 'version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|sortie vid[ée]o|dvd|blu-?ray|censure|restauration';

INSERT INTO TMP_CANDIDATE_SECTION
SELECT 'songs', ITEM_TYPE, LANG, ID_WIKIDATA, LOWER(TITLE), CHAR_LENGTH(COALESCE(CONTENT_MD, CONTENT))
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE IN ('movie', 'serie') AND LANG IN ('en', 'fr')
  AND LOWER(TITLE) REGEXP 'soundtrack|music|songs?|musique|bande originale|bande.son|chansons?';

-- 1. Pages in the corpus (the denominator).
SELECT ITEM_TYPE, LANG, COUNT(*) AS PAGES
FROM T_WC_WIKIPEDIA_PAGE_LANG
WHERE COALESCE(DELETED, 0) = 0 AND PAGE_EXISTS = 1 AND ITEM_TYPE IN ('movie', 'serie') AND LANG IN ('en', 'fr')
GROUP BY ITEM_TYPE, LANG
ORDER BY ITEM_TYPE, LANG;

-- 2. Per family: sections, pages carrying one, total and average characters per page.
SELECT FAM, ITEM_TYPE, LANG,
       COUNT(*) AS SECTIONS,
       COUNT(DISTINCT ID_WIKIDATA) AS PAGES,
       SUM(CHARS) AS TOTAL_CHARS,
       ROUND(SUM(CHARS) / COUNT(DISTINCT ID_WIKIDATA)) AS CHARS_PER_PAGE
FROM TMP_CANDIDATE_SECTION
GROUP BY FAM, ITEM_TYPE, LANG
ORDER BY FAM, ITEM_TYPE, LANG;

-- 3. Movies with the family in EN, in FR only, and in both (the FR-only share is what a
--    French pass would add).
SELECT FAM,
       SUM(HAS_EN = 1 AND HAS_FR = 0) AS EN_ONLY,
       SUM(HAS_EN = 0 AND HAS_FR = 1) AS FR_ONLY,
       SUM(HAS_EN = 1 AND HAS_FR = 1) AS BOTH_LANGS
FROM (
  SELECT FAM, ID_WIKIDATA, MAX(LANG = 'en') AS HAS_EN, MAX(LANG = 'fr') AS HAS_FR
  FROM TMP_CANDIDATE_SECTION
  WHERE ITEM_TYPE = 'movie'
  GROUP BY FAM, ID_WIKIDATA
) x
GROUP BY FAM
ORDER BY FAM;

-- 4. The 25 most frequent titles per family, item type and language.
SELECT FAM, ITEM_TYPE, LANG, RK, N, TITLE
FROM (
  SELECT FAM, ITEM_TYPE, LANG, TITLE, COUNT(*) AS N,
         ROW_NUMBER() OVER (PARTITION BY FAM, ITEM_TYPE, LANG ORDER BY COUNT(*) DESC) AS RK
  FROM TMP_CANDIDATE_SECTION
  GROUP BY FAM, ITEM_TYPE, LANG, TITLE
) t
WHERE RK <= 25
ORDER BY FAM, ITEM_TYPE, LANG, RK;
