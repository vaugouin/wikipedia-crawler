-- Critical reception labels: is the vocabulary really in the Reception sections of the
-- English movie pages, and how much text would a classifier have to read?
-- A section is "reception-like" when its title (H2, or composite "H2 - H3") names the
-- reception, the critics, the box office, the legacy or the accolades.
-- Read-only. English movies only (162,601 pages with sections on 2026-11-27).

-- 1. The 60 most frequent reception-like section titles.
SELECT TITLE, COUNT(*) AS PAGES
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE ITEM_TYPE = 'movie' AND LANG = 'en'
  AND (TITLE LIKE '%recep%' OR TITLE LIKE '%critic%' OR TITLE LIKE '%respon%' OR TITLE LIKE '%review%'
    OR TITLE LIKE '%box office%' OR TITLE LIKE '%legacy%' OR TITLE LIKE '%accolade%' OR TITLE LIKE '%award%'
    OR TITLE LIKE '%controvers%' OR TITLE LIKE '%censor%' OR TITLE LIKE '%impact%' OR TITLE LIKE '%release%')
GROUP BY TITLE
ORDER BY PAGES DESC
LIMIT 80;

-- 2. Pages and text volume per family of section (bytes of CONTENT_MD, else CONTENT).
SELECT FAMILY, COUNT(DISTINCT ID_WIKIDATA) AS PAGES, COUNT(*) AS SECTIONS,
       ROUND(AVG(BYTES)) AS AVG_SECTION_BYTES, MAX(BYTES) AS MAX_SECTION_BYTES,
       ROUND(SUM(BYTES) / 1048576) AS TOTAL_MB
FROM (
    SELECT ID_WIKIDATA,
           CASE WHEN TITLE LIKE '%box office%' THEN '2 box office'
                WHEN TITLE LIKE '%recep%' OR TITLE LIKE '%critic%' OR TITLE LIKE '%respon%' OR TITLE LIKE '%review%' THEN '1 reception'
                WHEN TITLE LIKE '%legacy%' OR TITLE LIKE '%impact%' THEN '3 legacy'
                WHEN TITLE LIKE '%accolade%' OR TITLE LIKE '%award%' THEN '4 accolades'
                ELSE '5 controversy or censorship' END AS FAMILY,
           LENGTH(COALESCE(CONTENT_MD, CONTENT)) AS BYTES
    FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
    WHERE ITEM_TYPE = 'movie' AND LANG = 'en'
      AND (TITLE LIKE '%recep%' OR TITLE LIKE '%critic%' OR TITLE LIKE '%respon%' OR TITLE LIKE '%review%'
        OR TITLE LIKE '%box office%' OR TITLE LIKE '%legacy%' OR TITLE LIKE '%accolade%' OR TITLE LIKE '%award%'
        OR TITLE LIKE '%controvers%' OR TITLE LIKE '%censor%' OR TITLE LIKE '%impact%')
) T
GROUP BY FAMILY
ORDER BY FAMILY;

-- 3. Pages with at least one reception, box office or legacy section, and their text per page.
SELECT COUNT(*) AS PAGES, ROUND(AVG(BYTES)) AS AVG_PAGE_BYTES,
       SUM(BYTES > 8000) AS PAGES_OVER_8KB, SUM(BYTES > 20000) AS PAGES_OVER_20KB,
       ROUND(SUM(BYTES) / 1048576) AS TOTAL_MB
FROM (
    SELECT ID_WIKIDATA, SUM(LENGTH(COALESCE(CONTENT_MD, CONTENT))) AS BYTES
    FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
    WHERE ITEM_TYPE = 'movie' AND LANG = 'en'
      AND (TITLE LIKE '%recep%' OR TITLE LIKE '%critic%' OR TITLE LIKE '%respon%' OR TITLE LIKE '%review%'
        OR TITLE LIKE '%box office%' OR TITLE LIKE '%legacy%' OR TITLE LIKE '%impact%')
    GROUP BY ID_WIKIDATA
) T;

SET SESSION group_concat_max_len = 8000000;

-- 4. Vocabulary: number of pages whose reception, box office or legacy sections carry each phrase.
--    LIKE is case-insensitive under utf8mb4_unicode_ci.
SELECT COUNT(*) AS PAGES,
       SUM(T LIKE '%critical acclaim%' OR T LIKE '%critically acclaimed%' OR T LIKE '%universal acclaim%' OR T LIKE '%widespread acclaim%') AS ACCLAIM,
       SUM(T LIKE '%positive reviews%' OR T LIKE '%favorable reviews%' OR T LIKE '%favourable reviews%') AS POSITIVE_REVIEWS,
       SUM(T LIKE '%mixed reviews%' OR T LIKE '%mixed-to-%' OR T LIKE '%mixed to %') AS MIXED_REVIEWS,
       SUM(T LIKE '%negative reviews%' OR T LIKE '%unfavorable reviews%' OR T LIKE '%unfavourable reviews%') AS NEGATIVE_REVIEWS,
       SUM(T LIKE '%panned%') AS PANNED,
       SUM(T LIKE '%polariz%' OR T LIKE '%polaris%' OR T LIKE '%divided critics%' OR T LIKE '%critics were divided%') AS POLARIZED,
       SUM(T LIKE '%box-office bomb%' OR T LIKE '%box office bomb%' OR T LIKE '%box-office failure%' OR T LIKE '%box office failure%' OR T LIKE '%box-office flop%' OR T LIKE '%box office flop%' OR T LIKE '%commercial failure%' OR T LIKE '%box-office disappointment%' OR T LIKE '%box office disappointment%') AS BOX_OFFICE_FAILURE,
       SUM(T LIKE '%box-office success%' OR T LIKE '%box office success%' OR T LIKE '%commercial success%' OR T LIKE '%box-office hit%' OR T LIKE '%box office hit%') AS BOX_OFFICE_SUCCESS,
       SUM(T LIKE '%highest-grossing%' OR T LIKE '%highest grossing%') AS HIGHEST_GROSSING,
       SUM(T LIKE '%sleeper hit%') AS SLEEPER_HIT,
       SUM(T LIKE '%blockbuster%') AS BLOCKBUSTER,
       SUM(T LIKE '%cult film%' OR T LIKE '%cult classic%' OR T LIKE '%cult following%' OR T LIKE '%cult status%') AS CULT,
       SUM(T LIKE '%greatest films%' OR T LIKE '%best films of all time%' OR T LIKE '%greatest film%') AS GREATEST_FILMS,
       SUM(T LIKE '%worst films%' OR T LIKE '%worst film%' OR T LIKE '%so bad it%') AS WORST_FILMS,
       SUM(T LIKE '%masterpiece%') AS MASTERPIECE,
       SUM(T LIKE '%reapprais%' OR T LIKE '%re-evaluat%' OR T LIKE '%reevaluat%' OR T LIKE '%reassess%' OR T LIKE '%retrospective review%' OR T LIKE '%in retrospect%') AS REAPPRAISED,
       SUM(T LIKE '%ahead of its time%') AS AHEAD_OF_ITS_TIME,
       SUM(T LIKE '%underrated%' OR T LIKE '%overlooked%' OR T LIKE '%underappreciated%') AS UNDERRATED,
       SUM(T LIKE '%overrated%') AS OVERRATED,
       SUM(T LIKE '%influential%' OR T LIKE '%influenced%') AS INFLUENTIAL,
       SUM(T LIKE '%landmark%' OR T LIKE '%groundbreaking%' OR T LIKE '%ground-breaking%') AS LANDMARK,
       SUM(T LIKE '%controvers%') AS CONTROVERSY,
       SUM(T LIKE '%banned%' OR T LIKE '%censor%') AS BANNED_CENSORED,
       SUM(T LIKE '%National Film Registry%') AS NATIONAL_FILM_REGISTRY,
       SUM(T LIKE '%standing ovation%') AS STANDING_OVATION,
       SUM(T LIKE '%contemporary review%' OR T LIKE '%upon release%' OR T LIKE '%upon its release%' OR T LIKE '%at the time of its release%') AS AT_RELEASE_WORDING,
       SUM(T LIKE '%retrospective%') AS RETROSPECTIVE_WORDING,
       SUM(T LIKE '%Rotten Tomatoes%') AS ROTTEN_TOMATOES,
       SUM(T LIKE '%Metacritic%') AS METACRITIC,
       SUM(T LIKE '%CinemaScore%') AS CINEMASCORE,
       SUM(T LIKE '%Golden Raspberry%' OR T LIKE '%Razzie%') AS RAZZIE
FROM (
    SELECT ID_WIKIDATA, GROUP_CONCAT(COALESCE(CONTENT_MD, CONTENT) SEPARATOR ' ') AS T
    FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
    WHERE ITEM_TYPE = 'movie' AND LANG = 'en'
      AND (TITLE LIKE '%recep%' OR TITLE LIKE '%critic%' OR TITLE LIKE '%respon%' OR TITLE LIKE '%review%'
        OR TITLE LIKE '%box office%' OR TITLE LIKE '%legacy%' OR TITLE LIKE '%impact%')
    GROUP BY ID_WIKIDATA
) P;

-- 5. Same vocabulary in the first section of the page (the lead), where Wikipedia sums the
--    reception up in one sentence, for the movies that have no reception section at all.
SELECT COUNT(*) AS LEADS,
       SUM(T LIKE '%critical acclaim%' OR T LIKE '%critically acclaimed%' OR T LIKE '%universal acclaim%' OR T LIKE '%widespread acclaim%') AS ACCLAIM,
       SUM(T LIKE '%positive reviews%' OR T LIKE '%favorable reviews%' OR T LIKE '%favourable reviews%') AS POSITIVE_REVIEWS,
       SUM(T LIKE '%mixed reviews%' OR T LIKE '%mixed-to-%' OR T LIKE '%mixed to %') AS MIXED_REVIEWS,
       SUM(T LIKE '%negative reviews%' OR T LIKE '%panned%') AS NEGATIVE_OR_PANNED,
       SUM(T LIKE '%box-office bomb%' OR T LIKE '%box office bomb%' OR T LIKE '%box-office failure%' OR T LIKE '%box office failure%' OR T LIKE '%commercial failure%') AS BOX_OFFICE_FAILURE,
       SUM(T LIKE '%box-office success%' OR T LIKE '%box office success%' OR T LIKE '%commercial success%') AS BOX_OFFICE_SUCCESS,
       SUM(T LIKE '%highest-grossing%' OR T LIKE '%highest grossing%') AS HIGHEST_GROSSING,
       SUM(T LIKE '%cult film%' OR T LIKE '%cult classic%' OR T LIKE '%cult following%' OR T LIKE '%cult status%') AS CULT,
       SUM(T LIKE '%greatest films%' OR T LIKE '%greatest film%' OR T LIKE '%best films of all time%') AS GREATEST_FILMS,
       SUM(T LIKE '%worst films%' OR T LIKE '%worst film%') AS WORST_FILMS,
       SUM(T LIKE '%controvers%') AS CONTROVERSY,
       SUM(T LIKE '%National Film Registry%') AS NATIONAL_FILM_REGISTRY,
       ROUND(AVG(LENGTH(T))) AS AVG_LEAD_BYTES
FROM (
    SELECT s.ID_WIKIDATA, COALESCE(s.CONTENT_MD, s.CONTENT) AS T
    FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s
    WHERE s.ITEM_TYPE = 'movie' AND s.LANG = 'en' AND s.DISPLAY_ORDER = 1
) L;

-- 6. What the first section is called, to confirm that DISPLAY_ORDER = 1 is the lead.
SELECT TITLE, COUNT(*) AS PAGES
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE ITEM_TYPE = 'movie' AND LANG = 'en' AND DISPLAY_ORDER = 1
GROUP BY TITLE ORDER BY PAGES DESC LIMIT 5;

-- 7. Twelve excerpts around "cult" and around "box office bomb", to read how the label is worded.
SELECT ID_WIKIDATA, TITLE,
       SUBSTRING(COALESCE(CONTENT_MD, CONTENT), GREATEST(1, LOCATE('cult ', COALESCE(CONTENT_MD, CONTENT)) - 150), 400) AS EXCERPT
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE ITEM_TYPE = 'movie' AND LANG = 'en' AND TITLE LIKE '%recep%'
  AND COALESCE(CONTENT_MD, CONTENT) LIKE '% cult %'
  AND ID_ROW % 97 = 3
LIMIT 6;

SELECT ID_WIKIDATA, TITLE,
       SUBSTRING(COALESCE(CONTENT_MD, CONTENT), GREATEST(1, LOCATE('bomb', COALESCE(CONTENT_MD, CONTENT)) - 150), 400) AS EXCERPT
FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
WHERE ITEM_TYPE = 'movie' AND LANG = 'en' AND TITLE LIKE '%box office%'
  AND COALESCE(CONTENT_MD, CONTENT) LIKE '%bomb%'
  AND ID_ROW % 97 = 3
LIMIT 6;
