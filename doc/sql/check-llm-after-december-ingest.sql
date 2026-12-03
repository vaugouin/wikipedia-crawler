-- After the December 2026 snapshot ingest: did the LLM extractions run on the new text, and only
-- on what changed? Read-only.
--   1. the ingest state (start, end, snapshot date of each language, status);
--   2. reception labels: films read per day and language (TIM_LABELED), last 10 days;
--   3. production facts: pages read per day and language (TIM_READ);
--   4. influence, versions, songs: pages read per day, task and language;
--   5. Wikipedia pages written per day and language by the ingest (TIM_UPDATED), last 10 days.

SELECT VAR_NAME, VAR_VALUE, TIM_UPDATED
FROM T_WC_SERVER_VARIABLE
WHERE VAR_NAME LIKE 'strwikipediadumpingest%' AND VAR_NAME NOT LIKE '%chunksdone'
ORDER BY VAR_NAME;

SELECT DATE(TIM_LABELED) AS DAY, LANG, COUNT(*) AS FILMS
FROM T_WC_T2S_MOVIE_RECEPTION
WHERE TIM_LABELED >= CURDATE() - INTERVAL 10 DAY
GROUP BY DATE(TIM_LABELED), LANG
ORDER BY DAY, LANG;

SELECT DATE(TIM_READ) AS DAY, LANG, COUNT(*) AS PAGES
FROM T_WC_T2S_MOVIE_PRODUCTION_READ
GROUP BY DATE(TIM_READ), LANG
ORDER BY DAY, LANG;

SELECT DATE(TIM_READ) AS DAY, TASK, LANG, COUNT(*) AS PAGES
FROM T_WC_T2S_WIKIPEDIA_LLM_READ
GROUP BY DATE(TIM_READ), TASK, LANG
ORDER BY DAY, TASK, LANG;

SELECT DATE(TIM_UPDATED) AS DAY, LANG, COUNT(*) AS PAGES
FROM T_WC_WIKIPEDIA_PAGE_LANG
WHERE TIM_UPDATED >= CURDATE() - INTERVAL 10 DAY
GROUP BY DATE(TIM_UPDATED), LANG
ORDER BY DAY, LANG;
