-- Influence (WIKIPEDIA-CRAWLER-034) and versions (-035), French pass: the text of the French movie
-- pages that the English pass did not read for the same family, for work_facts_run.py --lang fr
-- (Claude Haiku 5.5, prompts of work_facts_pilot.py in their French variant). Read-only.
-- Same shape as export-work-facts-text-en-movie.sql: the lead (cut at 3,000 characters) and the
-- sections of the family (cut at 14,000), base64 in pieces of 2,000 characters, one row per piece.
-- The French title patterns come from check-work-facts-fr-coverage-20261202.txt:
--   influence: postérité, héritage, influence(s), hommage, références à d'autres œuvres, références
--     culturelles, clins d'œil, parodie, culture populaire, inspiration, and "autour du film" and
--     "anecdotes", where French pages keep their homages and references; footnotes ("notes et
--     références", plain "références"), reviews, shooting places, music and box office left out;
--   versions: versions, version longue, director's cut, éditions vidéo, vidéographie, sorties vidéo
--     and DVD, Blu-ray, censure, restauration, colorisation, fin alternative; the French dub
--     ("version française"), video games and cast lists left out.
-- A film the English pass read for a family (its English page has a section of that family) is left
-- out of that family: English holds its facts, the French pass only adds films.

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

CREATE TEMPORARY TABLE TMP_FR_I (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_FR_I
SELECT DISTINCT s.ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s
LEFT JOIN TMP_EN_I e ON e.ID_WIKIDATA = s.ID_WIKIDATA
WHERE COALESCE(s.DELETED, 0) = 0 AND s.ITEM_TYPE = 'movie' AND s.LANG = 'fr' AND s.DISPLAY_ORDER > 1
  AND e.ID_WIKIDATA IS NULL
  AND LOWER(s.TITLE) REGEXP 'post[ée]rit|h[ée]ritage|influence|hommage|r[ée]f[ée]rences? (à|a|aux|dans|culturelle)|clins? d|parodi|culture populaire|allusion|inspiration|autour du film|anecdote'
  AND LOWER(s.TITLE) NOT REGEXP 'notes et|critique|lieux de tournage|produits d|bande originale|musique|chanson|r[ée]ception|box-office';

SELECT 'I' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM TMP_FR_I x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'fr'
    WHERE COALESCE(p.DELETED, 0) = 0
      AND (p.DISPLAY_ORDER = 1
        OR (LOWER(p.TITLE) REGEXP 'post[ée]rit|h[ée]ritage|influence|hommage|r[ée]f[ée]rences? (à|a|aux|dans|culturelle)|clins? d|parodi|culture populaire|allusion|inspiration|autour du film|anecdote'
            AND LOWER(p.TITLE) NOT REGEXP 'notes et|critique|lieux de tournage|produits d|bande originale|musique|chanson|r[ée]ception|box-office'))
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

CREATE TEMPORARY TABLE TMP_FR_V (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_FR_V
SELECT DISTINCT s.ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s
LEFT JOIN TMP_EN_V e ON e.ID_WIKIDATA = s.ID_WIKIDATA
WHERE COALESCE(s.DELETED, 0) = 0 AND s.ITEM_TYPE = 'movie' AND s.LANG = 'fr' AND s.DISPLAY_ORDER > 1
  AND e.ID_WIKIDATA IS NULL
  AND LOWER(s.TITLE) REGEXP 'version longue|versions|version (courte|longue|int[ée]grale|restaur|censur|colori|alternative|du r[ée]alisateur|director)|director|[ée]ditions? (en )?vid[ée]o|[ée]ditions? (dvd|blu)|vid[ée]ographie|sorties? (en )?(vid[ée]o|dvd|blu)|^dvd|- dvd|blu-?ray|censure|restauration|colorisation|fin alternative|montage (alternatif|du r[ée]alisateur)'
  AND LOWER(s.TITLE) NOT REGEXP 'version.? fran|jeu vid|distribution';

SELECT 'V' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM TMP_FR_V x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'fr'
    WHERE COALESCE(p.DELETED, 0) = 0
      AND (p.DISPLAY_ORDER = 1
        OR (LOWER(p.TITLE) REGEXP 'version longue|versions|version (courte|longue|int[ée]grale|restaur|censur|colori|alternative|du r[ée]alisateur|director)|director|[ée]ditions? (en )?vid[ée]o|[ée]ditions? (dvd|blu)|vid[ée]ographie|sorties? (en )?(vid[ée]o|dvd|blu)|^dvd|- dvd|blu-?ray|censure|restauration|colorisation|fin alternative|montage (alternatif|du r[ée]alisateur)'
            AND LOWER(p.TITLE) NOT REGEXP 'version.? fran|jeu vid|distribution'))
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;
