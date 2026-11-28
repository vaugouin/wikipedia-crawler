-- Critical reception labels, pilot: the text of about 500 English movie pages, for a first
-- classification run with Claude Haiku 5.5 (reference: Claude Sonnet 5.5).
-- Read-only. For each sampled film: the lead (DISPLAY_ORDER = 1) and the sections whose title
-- names the reception, the critics, the box office, the legacy, a controversy or censorship.
--
-- The runner prints tables (mariadb -t), which pads every row to the widest one and breaks on
-- the newlines and pipes of the text. So the text travels as base64, cut in pieces of 2,000
-- characters: one row per piece, N numbering the pieces of a section. A section is cut at
-- 14,000 characters before encoding (145 pages of 75,529 carry more than 20 KB of such text).
--
-- SAMPLE A: films drawn at random on a hash of their Qid (1 in 190 of the 162,601 pages:
--           about 400 with a reception section, the others with their lead only).
-- SAMPLE B: about 100 films that have a Legacy, Impact, Controversy or Censorship section
--           (1 in 50 of them), since the legacy and event labels are rare in sample A.

SELECT 'A' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT ID_WIKIDATA, DISPLAY_ORDER, TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(CONTENT_MD, CONTENT), 14000)), CHAR(10), '') AS B
    FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
    WHERE ITEM_TYPE = 'movie' AND LANG = 'en'
      AND CRC32(ID_WIKIDATA) % 190 = 11
      AND (DISPLAY_ORDER = 1
        OR TITLE LIKE '%recep%' OR TITLE LIKE '%critic%' OR TITLE LIKE '%respon%' OR TITLE LIKE '%review%'
        OR TITLE LIKE '%box office%' OR TITLE LIKE '%legacy%' OR TITLE LIKE '%impact%'
        OR TITLE LIKE '%controvers%' OR TITLE LIKE '%censor%' OR TITLE LIKE '%banned%')
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'B' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), 14000)), CHAR(10), '') AS B
    FROM (
        SELECT DISTINCT ID_WIKIDATA
        FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
        WHERE ITEM_TYPE = 'movie' AND LANG = 'en'
          AND (TITLE LIKE '%legacy%' OR TITLE LIKE '%impact%' OR TITLE LIKE '%controvers%' OR TITLE LIKE '%censor%')
          AND CRC32(ID_WIKIDATA) % 50 = 3
          AND CRC32(ID_WIKIDATA) % 190 <> 11
    ) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = 'en'
    WHERE p.DISPLAY_ORDER = 1
       OR p.TITLE LIKE '%recep%' OR p.TITLE LIKE '%critic%' OR p.TITLE LIKE '%respon%' OR p.TITLE LIKE '%review%'
       OR p.TITLE LIKE '%box office%' OR p.TITLE LIKE '%legacy%' OR p.TITLE LIKE '%impact%'
       OR p.TITLE LIKE '%controvers%' OR p.TITLE LIKE '%censor%' OR p.TITLE LIKE '%banned%'
) s
JOIN (SELECT 0 AS N UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
      UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;
