-- T_WC_COUNTRY, the name-to-code reference of tmdb-person-preprocess (English and French names,
-- aliases separated by |), dumped to check that every country named in the banned and censored
-- DETAIL values of T_WC_T2S_MOVIE_RECEPTION_LABEL is found there, before reception_countries.py
-- reads it instead of its own list. Read-only. Tab-separated, one row per country, defunct
-- countries included (DELETED = 1).
SELECT COUNTRY_CODE, DELETED, IS_DEFUNCT, COUNTRY_NAME_EN, COUNTRY_NAME_FR,
       REPLACE(REPLACE(COUNTRY_ALIASES, CHAR(10), ' '), CHAR(13), ' ') AS COUNTRY_ALIASES
FROM T_WC_COUNTRY
ORDER BY COUNTRY_CODE;
