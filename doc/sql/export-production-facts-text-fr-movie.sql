-- Production facts, French pass (WIKIPEDIA-CRAWLER-032 casting candidates, -033 production events):
-- the text of the French movie pages that the English pass did not read, for production_facts_run.py
-- --lang fr (Claude Haiku 5.5, prompt v3 in its French variant).
-- Read-only. Same shape as export-production-facts-text-en-movie-<k>.sql: the lead (cut at 3,000
-- characters) and the production sections (cut at 14,000), as base64 cut in pieces of 2,000
-- characters, one row per piece.
-- The French pattern comes from check-production-facts-fr-coverage-20261201.txt: "production" and its
-- subsections (tournage, attribution des rôles, genèse et développement, casting, choix des interprètes),
-- plus "autour du film" and "anecdotes", where French pages keep the casting and shooting anecdotes.
-- Music, cast list, technical sheet and companies are left out.
-- A film the English pass read (its English page has a production section) is left out: English
-- holds the facts of that film, the French pass only adds films.

CREATE TEMPORARY TABLE TMP_EN_READ (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_EN_READ
SELECT DISTINCT ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
  AND LOWER(TITLE) REGEXP 'production|development|filming|photography|reshoot|casting|pre-production|post-production'
  AND LOWER(TITLE) NOT REGEXP 'broadcasting';

CREATE TEMPORARY TABLE TMP_FR_FILM (ID_WIKIDATA varchar(20) NOT NULL PRIMARY KEY)
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT IGNORE INTO TMP_FR_FILM
SELECT DISTINCT s.ID_WIKIDATA FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s
LEFT JOIN TMP_EN_READ e ON e.ID_WIKIDATA = s.ID_WIKIDATA
WHERE COALESCE(s.DELETED, 0) = 0 AND s.ITEM_TYPE = 'movie' AND s.LANG = 'fr' AND s.DISPLAY_ORDER > 1
  AND e.ID_WIKIDATA IS NULL
  AND LOWER(s.TITLE) REGEXP 'production|d[ée]veloppement|tournage|casting|attribution des r[ôo]les|distribution des r[ôo]les|choix des (acteurs|interpr[èe]tes)|gen[èe]se|prises? de vues?|autour du film|anecdotes'
  AND LOWER(s.TITLE) NOT REGEXP 'soci[ée]t[ée]s? de production|maisons? de production|fiche technique|musique|bande originale|chanson';

SELECT 'A' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM TMP_FR_FILM x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'fr'
    WHERE COALESCE(p.DELETED, 0) = 0
      AND (p.DISPLAY_ORDER = 1
        OR (LOWER(p.TITLE) REGEXP 'production|d[ée]veloppement|tournage|casting|attribution des r[ôo]les|distribution des r[ôo]les|choix des (acteurs|interpr[èe]tes)|gen[èe]se|prises? de vues?|autour du film|anecdotes'
            AND LOWER(p.TITLE) NOT REGEXP 'soci[ée]t[ée]s? de production|maisons? de production|fiche technique|musique|bande originale|chanson'))
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;
