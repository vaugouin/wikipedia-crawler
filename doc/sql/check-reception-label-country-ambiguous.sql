-- Evidence of the banned and censored DETAIL values whose country reception_countries.py has to
-- guess (Georgia the country or the US state, Worcester in England or Massachusetts, Korea,
-- Punjab next to the UAE), before migration-reception-label-country.sql loads them. Read-only.
SELECT mrl.ID_RECEPTION_LABEL, mrl.ID_WIKIDATA, mrl.DETAIL, LEFT(mrl.EVIDENCE, 400) AS EVIDENCE
FROM T_WC_T2S_MOVIE_RECEPTION_LABEL mrl
WHERE mrl.ID_RECEPTION_LABEL IN (14, 15) AND COALESCE(mrl.DELETED, 0) = 0
  AND mrl.DETAIL IN ('Georgia', 'China, Georgia', 'Worcester', 'Korea', 'UAE, Punjab', 'Kelly Country',
                     'England', 'Jerusalem', 'within a 30-mile (48 km) radius of Portland')
ORDER BY mrl.DETAIL;
