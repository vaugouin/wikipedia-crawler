-- Influence (WIKIPEDIA-CRAWLER-034) and versions (WIKIPEDIA-CRAWLER-035), full run: the text of every
-- English movie page with a section of the family, for Claude Haiku 5.5 (work_facts_run.py). Read-only.
-- Same form and title patterns as sample-work-facts-pilot.sql (lead cut at 3,000 characters, sections
-- at 14,000, base64 pieces of 2,000 characters). Four statements, each family in two halves by the hash
-- of the Qid, so that no statement nears the 600-second limit of the agent account.

SELECT 'I' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM (
        SELECT DISTINCT ID_WIKIDATA
        FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
        WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
          AND CRC32(ID_WIKIDATA) % 2 = 0
          AND LOWER(TITLE) REGEXP 'legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|cultural references'
    ) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE COALESCE(p.DELETED, 0) = 0
      AND (p.DISPLAY_ORDER = 1 OR (LOWER(p.TITLE) REGEXP 'legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|cultural references'))
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'I' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM (
        SELECT DISTINCT ID_WIKIDATA
        FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
        WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
          AND CRC32(ID_WIKIDATA) % 2 = 1
          AND LOWER(TITLE) REGEXP 'legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|cultural references'
    ) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE COALESCE(p.DELETED, 0) = 0
      AND (p.DISPLAY_ORDER = 1 OR (LOWER(p.TITLE) REGEXP 'legacy|influence|popular culture|cultural impact|homage|tribute|allusion|parod|cultural references'))
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'V' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM (
        SELECT DISTINCT ID_WIKIDATA
        FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
        WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
          AND CRC32(ID_WIKIDATA) % 2 = 0
          AND LOWER(TITLE) REGEXP 'version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|dvd|blu-?ray'
          AND LOWER(TITLE) NOT REGEXP 'version (fran|orig)|extended cast'
    ) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE COALESCE(p.DELETED, 0) = 0
      AND (p.DISPLAY_ORDER = 1 OR (LOWER(p.TITLE) REGEXP 'version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|dvd|blu-?ray' AND LOWER(p.TITLE) NOT REGEXP 'version (fran|orig)|extended cast'))
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'V' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, 3000, 14000))), CHAR(10), '') AS B
    FROM (
        SELECT DISTINCT ID_WIKIDATA
        FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
        WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE = 'movie' AND LANG = 'en'
          AND CRC32(ID_WIKIDATA) % 2 = 1
          AND LOWER(TITLE) REGEXP 'version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|dvd|blu-?ray'
          AND LOWER(TITLE) NOT REGEXP 'version (fran|orig)|extended cast'
    ) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE COALESCE(p.DELETED, 0) = 0
      AND (p.DISPLAY_ORDER = 1 OR (LOWER(p.TITLE) REGEXP 'version|director.?s cut|extended (cut|edition|version)|home media|home video|censor|restoration|dvd|blu-?ray' AND LOWER(p.TITLE) NOT REGEXP 'version (fran|orig)|extended cast'))
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;
