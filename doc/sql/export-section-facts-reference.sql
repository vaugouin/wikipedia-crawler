-- What the T2S tables hold today for the three extractions of section_facts_run.py (awards of
-- persons, filming places, causes of death): the closed lists the extracted names are matched to.
-- Read-only. Rows told apart by their first column, names in base64:
--   AW NO  awards and nominations (id, Wikidata item, English name, French name, parent award)
--   LO     places (id, item, names, type)
--   DE     causes and manners of death (id, item, names, persons who have it)

SELECT 'AW' AS K, a.ID_AWARD AS ID, COALESCE(a.ID_WIKIDATA, '') AS Q,
       REPLACE(TO_BASE64(COALESCE(a.AWARD_NAME, '')), CHAR(10), '') AS N, REPLACE(TO_BASE64(COALESCE(a.AWARD_NAME_FR, '')), CHAR(10), '') AS F,
       COALESCE(a.ID_AWARD_PARENT, '') AS X
FROM T_WC_T2S_AWARD a WHERE COALESCE(a.DELETED, 0) = 0;
SELECT 'NO' AS K, n.ID_NOMINATION AS ID, COALESCE(n.ID_WIKIDATA, '') AS Q,
       REPLACE(TO_BASE64(COALESCE(n.NOMINATION_NAME, '')), CHAR(10), '') AS N, REPLACE(TO_BASE64(COALESCE(n.NOMINATION_NAME_FR, '')), CHAR(10), '') AS F,
       '' AS X
FROM T_WC_T2S_NOMINATION n WHERE COALESCE(n.DELETED, 0) = 0;
SELECT 'LO' AS K, l.ID_LOCATION AS ID, COALESCE(l.ID_WIKIDATA, '') AS Q,
       REPLACE(TO_BASE64(COALESCE(l.LOCATION_NAME, '')), CHAR(10), '') AS N, REPLACE(TO_BASE64(COALESCE(l.LOCATION_NAME_FR, '')), CHAR(10), '') AS F,
       COALESCE(l.LOCATION_TYPE, '') AS X
FROM T_WC_T2S_LOCATION l WHERE COALESCE(l.DELETED, 0) = 0;
SELECT 'DE' AS K, d.ID_DEATH AS ID, COALESCE(d.ID_WIKIDATA, '') AS Q,
       REPLACE(TO_BASE64(COALESCE(d.DEATH_NAME, '')), CHAR(10), '') AS N, REPLACE(TO_BASE64(COALESCE(d.DEATH_NAME_FR, '')), CHAR(10), '') AS F,
       CONCAT(d.DEATH_SOURCE, ' ', COALESCE(d.PERSON_COUNT, 0)) AS X
FROM T_WC_T2S_DEATH d WHERE COALESCE(d.DELETED, 0) = 0;
-- AN: each place and the larger places that contain it.
SELECT 'AN' AS K, l.ID_WIKIDATA AS Q, u.ID_WIKIDATA AS ABOVE
FROM T_WC_T2S_LOCATION_ANCESTOR x
JOIN T_WC_T2S_LOCATION l ON l.ID_LOCATION = x.ID_LOCATION
JOIN T_WC_T2S_LOCATION u ON u.ID_LOCATION = x.ID_ANCESTOR;
