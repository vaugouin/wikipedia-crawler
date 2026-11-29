-- DETAIL values of the censored label (15) in T_WC_T2S_MOVIE_RECEPTION_LABEL, to map them to
-- ISO country codes for a reception label country table. Read-only. The banned label (14) is in
-- check-reception-label-detail-countries.sql, whose row limit cut this label off.
SELECT mrl.DETAIL, COUNT(*) AS N
FROM T_WC_T2S_MOVIE_RECEPTION_LABEL mrl
WHERE COALESCE(mrl.DELETED,0) = 0 AND mrl.ID_RECEPTION_LABEL = 15
GROUP BY mrl.DETAIL
ORDER BY N DESC, mrl.DETAIL
LIMIT 1000;

-- Banned values beyond the first run's limit, complete list
SELECT mrl.DETAIL, COUNT(*) AS N
FROM T_WC_T2S_MOVIE_RECEPTION_LABEL mrl
WHERE COALESCE(mrl.DELETED,0) = 0 AND mrl.ID_RECEPTION_LABEL = 14
GROUP BY mrl.DETAIL
ORDER BY N DESC, mrl.DETAIL
LIMIT 1000;
