-- Parity check of wikipedia_llm_auto.py before its first run: the raw sections of a sample of movie
-- pages, from which the module rebuilds the text it would send to the model. Its hash must equal the
-- hash of the text the first runs sent (production facts, influence, versions; English and French),
-- or the first monthly run would read every page again. Read-only.
-- Sample: about 1 % of the English pages and 2.5 % of the French pages that have a section of one of
-- the three families (union of the title patterns; each family's own patterns and excludes are
-- applied by the module). Rows: | kind | Qid | order | piece | base64 title | base64 content |, kind
-- E (English section), F (French section), X (title of an English section of a sampled French page,
-- no content: it tells whether English holds the film). Content is cut as the module cuts it
-- (3,000 characters for the lead, 14,000 for a section), in pieces of 2,000 base64 characters.

CREATE TEMPORARY TABLE TMP_PARITY_EN (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_PARITY_EN
SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en' AND DISPLAY_ORDER > 1
  AND CRC32(CONCAT('parity-', ID_WIKIDATA)) % 100 = 0
  AND LOWER(TITLE) REGEXP 'production|development|filming|photography|reshoot|casting|legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|cultural references|version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|dvd|blu-?ray';

CREATE TEMPORARY TABLE TMP_PARITY_FR (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_PARITY_FR
SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'fr' AND DISPLAY_ORDER > 1
  AND CRC32(CONCAT('parity-', ID_WIKIDATA)) % 40 = 0
  AND LOWER(TITLE) REGEXP 'production|d[ée]veloppement|tournage|casting|attribution des r[ôo]les|distribution des r[ôo]les|choix des (acteurs|interpr[èe]tes)|gen[èe]se|prises? de vues?|autour du film|anecdotes|post[ée]rit|h[ée]ritage|influence|hommage|r[ée]f[ée]rences? (à|a|aux|dans|culturelle)|clins? d|parodi|culture populaire|allusion|inspiration|autour du film|anecdote|version longue|versions|version (courte|longue|int[ée]grale|restaur|censur|colori|alternative|du r[ée]alisateur|director)|director|[ée]ditions? (en )?vid[ée]o|[ée]ditions? (dvd|blu)|vid[ée]ographie|sorties? (en )?(vid[ée]o|dvd|blu)|^dvd|- dvd|blu-?ray|censure|restauration|colorisation|fin alternative|montage (alternatif|du r[ée]alisateur)';

SELECT 'E' AS K, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM TMP_PARITY_EN x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE COALESCE(p.DELETED, 0) = 0
      AND (p.DISPLAY_ORDER = 1 OR LOWER(p.TITLE) REGEXP 'production|development|filming|photography|reshoot|casting|legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|cultural references|version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|dvd|blu-?ray')
) s
JOIN (SELECT a.D + 10 * b.D AS N FROM
        (SELECT 0 AS D UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
         UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a,
        (SELECT 0 AS D UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) b) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'F' AS K, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM TMP_PARITY_FR x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'fr'
    WHERE COALESCE(p.DELETED, 0) = 0
      AND (p.DISPLAY_ORDER = 1 OR LOWER(p.TITLE) REGEXP 'production|d[ée]veloppement|tournage|casting|attribution des r[ôo]les|distribution des r[ôo]les|choix des (acteurs|interpr[èe]tes)|gen[èe]se|prises? de vues?|autour du film|anecdotes|post[ée]rit|h[ée]ritage|influence|hommage|r[ée]f[ée]rences? (à|a|aux|dans|culturelle)|clins? d|parodi|culture populaire|allusion|inspiration|autour du film|anecdote|version longue|versions|version (courte|longue|int[ée]grale|restaur|censur|colori|alternative|du r[ée]alisateur|director)|director|[ée]ditions? (en )?vid[ée]o|[ée]ditions? (dvd|blu)|vid[ée]ographie|sorties? (en )?(vid[ée]o|dvd|blu)|^dvd|- dvd|blu-?ray|censure|restauration|colorisation|fin alternative|montage (alternatif|du r[ée]alisateur)')
) s
JOIN (SELECT a.D + 10 * b.D AS N FROM
        (SELECT 0 AS D UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
         UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a,
        (SELECT 0 AS D UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) b) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'X' AS K, p.ID_WIKIDATA AS Q, p.DISPLAY_ORDER AS O, 0 AS N,
       REPLACE(TO_BASE64(p.TITLE), CHAR(10), '') AS T, 'AA==' AS C
FROM TMP_PARITY_FR x
JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
WHERE COALESCE(p.DELETED, 0) = 0 AND p.ITEM_TYPE = 'movie' AND p.TITLE IS NOT NULL
ORDER BY Q, O;
