-- After the migration, the correction and the loads of 2027-01-02: what the staging tables hold, against what was
-- prepared. Read-only. WIKIPEDIA-CRAWLER-037.
-- Expected: 630,024 award rows of persons (154,540 matched), 86,853 places (63,825), 17,249 causes of death (16,174),
-- 354 award rows of movies and series corrected.
SELECT 'awards of persons' AS WHAT, COUNT(*) AS ROWS_HELD, 630024 AS EXPECTED, SUM(AWARD_ID_WIKIDATA IS NOT NULL) AS MATCHED, 154540 AS EXPECTED_MATCHED, COUNT(DISTINCT ID_WIKIDATA) AS PAGES
FROM T_WC_T2S_WIKIPEDIA_AWARD WHERE ITEM_TYPE = 'person'
UNION ALL
SELECT 'filming places', COUNT(*), 86853, SUM(LOCATION_ID_WIKIDATA IS NOT NULL), 63825, COUNT(DISTINCT ID_WIKIDATA) FROM T_WC_T2S_WIKIPEDIA_PLACE
UNION ALL
SELECT 'causes of death', COUNT(*), 17249, SUM(DEATH_ID_WIKIDATA IS NOT NULL), 16174, COUNT(DISTINCT ID_WIKIDATA) FROM T_WC_T2S_WIKIPEDIA_DEATH;

-- Rows of movies and series touched on the day of the correction, the awards staging table being otherwise still
SELECT DATE(TIM_UPDATED) AS DAY_UPDATED, COUNT(*) AS ROWS_HELD, SUM(AWARD_ID_WIKIDATA IS NOT NULL) AS MATCHED
FROM T_WC_T2S_WIKIPEDIA_AWARD WHERE ITEM_TYPE IN ('movie', 'serie') GROUP BY DATE(TIM_UPDATED);

-- The column the merges look for, and what they have already given (only 'wikidata' until process 46, 72 and 89 run)
SELECT 'person causes' AS WHAT, `SOURCE`, COUNT(*) AS ROWS_HELD FROM T_WC_T2S_PERSON_DEATH GROUP BY `SOURCE`
UNION ALL
SELECT 'series places', `SOURCE`, COUNT(*) FROM T_WC_T2S_SERIE_LOCATION GROUP BY `SOURCE`;
