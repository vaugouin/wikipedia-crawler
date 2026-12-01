-- Collation of the ID_WIKIDATA columns that the loads of the Wikipedia facts join on. A join written
-- with COLLATE utf8mb4_general_ci on a column that is utf8mb4_unicode_ci cannot use the index of
-- either side: the load of 2026-12-01 hung on such a join (60,029 rows against T_WC_T2S_MOVIE).
SELECT TABLE_NAME, COLUMN_NAME, CHARACTER_SET_NAME, COLLATION_NAME
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE() AND COLUMN_NAME IN ('ID_WIKIDATA', 'TARGET_ID_WIKIDATA', 'PERSON_ID_WIKIDATA')
  AND (TABLE_NAME IN ('T_WC_T2S_MOVIE', 'T_WC_T2S_PERSON', 'T_WC_T2S_SERIE', 'T_WC_WIKIDATA_PERSON', 'T_WC_WIKIDATA_MOVIE',
                      'T_WC_WIKIDATA_SERIE', 'T_WC_WIKIPEDIA_PAGE_LANG_LINK', 'T_WC_WIKIDATA_ITEM')
       OR TABLE_NAME LIKE 'T_WC_T2S_MOVIE_%' OR TABLE_NAME LIKE 'T_WC_T2S_WORK_%' OR TABLE_NAME LIKE 'T_WC_T2S_SONG%')
ORDER BY TABLE_NAME, COLUMN_NAME;
