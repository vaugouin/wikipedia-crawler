-- Families of Wikipedia sections that hold facts for an existing T2S table, and how much of them
-- the structured tables already carry. Read-only (temporary tables, one scan of the section table).
--
-- The families come from doc/sql/check-section-title-census-20261231.txt (every section title of
-- movie, series and person pages). Each is a set of title patterns, applied to the lower-cased
-- composite title "Parent - Child", English and French patterns together:
--   awards     accolades, awards and nominations, distinctions, récompenses      -> *_AWARD, *_NOMINATION
--   filming    filming, locations, tournage                                       -> MOVIE_LOCATION, SERIE_LOCATION (role filming)
--   boxoffice  box office, commercial performance, entrées                        -> WORK_FINANCE, SOURCE_CLAIM
--   themes     themes, analysis, analyse                                          -> MOVIE_TOPIC, SERIE_TOPIC
--   sequel     sequel, remake, prequel, spin-off, suite, adaptations              -> WORK_INFLUENCE, collections
--   ratings    ratings, viewership, audiences (series)                            -> no table today
--   broadcast  broadcast, syndication, diffusion (series)                         -> SERIE_NETWORK
--   death      death, illness, mort, décès (persons)                              -> PERSON_DEATH
--   personal   personal life, family, vie privée (persons)                        -> no table today
--   education  early life, education, jeunesse, formation (persons)               -> PERSON_GROUP
--   dubbing    dubbing, voix françaises, doublage                                 -> no table today
--   fiche      fiche technique (French pages)                                     -> companies, release dates, technical
-- Sections already read by an extraction (reception, production, influence, versions, songs) are
-- not sized again here: doc/sql/check-extraction-candidates-sections.sql did it.

CREATE TEMPORARY TABLE TMP_GAP_SECTION (
  ITEM_TYPE varchar(20) NOT NULL,
  LANG varchar(10) NOT NULL,
  ID_WIKIDATA varchar(50) NOT NULL,
  F_AWARDS tinyint NOT NULL, F_FILMING tinyint NOT NULL, F_BOXOFFICE tinyint NOT NULL, F_THEMES tinyint NOT NULL,
  F_SEQUEL tinyint NOT NULL, F_RATINGS tinyint NOT NULL, F_BROADCAST tinyint NOT NULL, F_DEATH tinyint NOT NULL,
  F_PERSONAL tinyint NOT NULL, F_EDUCATION tinyint NOT NULL, F_DUBBING tinyint NOT NULL, F_FICHE tinyint NOT NULL,
  CHARS int DEFAULT NULL,
  HAS_TABLE tinyint NOT NULL,
  KEY (ITEM_TYPE, LANG)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO TMP_GAP_SECTION
SELECT ITEM_TYPE, LANG, ID_WIKIDATA,
       T REGEXP 'accolade|award|nomination|honou?rs|prizes?|recognition|distinction|r[ée]compense|palmar[èe]s|d[ée]coration|(^| )prix|s[ée]lections?$',
       T REGEXP 'filming|principal photography|shooting|locations?$|tournage',
       T REGEXP 'box.?office|commercial performance|gross|entr[ée]es|recettes',
       T REGEXP 'themes|^theme$|- theme$|analysis|interpretations?|symbolism|th[èe]mes?$|th[èe]mes? et|analyse' AND T NOT REGEXP 'theme (song|music|tune)',
       T REGEXP 'sequels?|remakes?|prequels?|spin-?offs?|reboot|franchise|(^| )suites?( |$)|adaptations?',
       ITEM_TYPE = 'serie' AND T REGEXP 'ratings?|viewership|audiences?',
       ITEM_TYPE = 'serie' AND T REGEXP 'broadcast|syndication|diffusion|transmissions',
       ITEM_TYPE = 'person' AND T REGEXP 'death|illness|(^| )mort|d[ée]c[èe]s|maladie|derni[èe]res ann[ée]es|later (life|years)',
       ITEM_TYPE = 'person' AND T REGEXP 'personal life|private life|family|marriage|relationships?|vie priv[ée]e|vie personnelle|famille',
       ITEM_TYPE = 'person' AND T REGEXP 'early life|education|early years|jeunesse|formation|enfance|[ée]tudes',
       T REGEXP 'dubbing|voix fran|voix qu[ée]b|doublage|version fran[cç]aise',
       T REGEXP 'fiche technique',
       CHAR_LENGTH(COALESCE(CONTENT_MD, CONTENT)),
       COALESCE(CONTENT_MD, '') LIKE '%|---%'
FROM (
  SELECT ITEM_TYPE, LANG, ID_WIKIDATA, LOWER(TITLE) AS T, CONTENT_MD, CONTENT
  FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION
  WHERE COALESCE(DELETED, 0) = 0 AND ITEM_TYPE IN ('movie', 'serie', 'person') AND LANG IN ('en', 'fr')
    AND DISPLAY_ORDER > 1 AND TITLE IS NOT NULL
    AND LOWER(TITLE) REGEXP 'accolade|award|nomination|honou?rs|prizes?|recognition|distinction|r[ée]compense|palmar[èe]s|d[ée]coration|(^| )prix|s[ée]lections?$|filming|principal photography|shooting|locations?$|tournage|box.?office|commercial performance|gross|entr[ée]es|recettes|theme|analysis|interpretations?|symbolism|th[èe]mes?|analyse|sequels?|remakes?|prequels?|spin-?offs?|reboot|franchise|(^| )suites?( |$)|adaptations?|ratings?|viewership|audiences?|broadcast|syndication|diffusion|transmissions|death|illness|(^| )mort|d[ée]c[èe]s|maladie|derni[èe]res ann[ée]es|later (life|years)|personal life|private life|family|marriage|relationships?|vie priv[ée]e|vie personnelle|famille|early life|education|early years|jeunesse|formation|enfance|[ée]tudes|dubbing|voix fran|voix qu[ée]b|doublage|version fran[cç]aise|fiche technique'
) s;

-- 1. Size of each family: pages, sections, characters, sections holding a table.
SELECT 'awards' AS FAM, ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA) AS PAGES, COUNT(*) AS SECTIONS, SUM(CHARS) AS CHARS, SUM(HAS_TABLE) AS WITH_TABLE FROM TMP_GAP_SECTION WHERE F_AWARDS = 1 GROUP BY ITEM_TYPE, LANG
UNION ALL SELECT 'filming', ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA), COUNT(*), SUM(CHARS), SUM(HAS_TABLE) FROM TMP_GAP_SECTION WHERE F_FILMING = 1 GROUP BY ITEM_TYPE, LANG
UNION ALL SELECT 'boxoffice', ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA), COUNT(*), SUM(CHARS), SUM(HAS_TABLE) FROM TMP_GAP_SECTION WHERE F_BOXOFFICE = 1 GROUP BY ITEM_TYPE, LANG
UNION ALL SELECT 'themes', ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA), COUNT(*), SUM(CHARS), SUM(HAS_TABLE) FROM TMP_GAP_SECTION WHERE F_THEMES = 1 GROUP BY ITEM_TYPE, LANG
UNION ALL SELECT 'sequel', ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA), COUNT(*), SUM(CHARS), SUM(HAS_TABLE) FROM TMP_GAP_SECTION WHERE F_SEQUEL = 1 GROUP BY ITEM_TYPE, LANG
UNION ALL SELECT 'ratings', ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA), COUNT(*), SUM(CHARS), SUM(HAS_TABLE) FROM TMP_GAP_SECTION WHERE F_RATINGS = 1 GROUP BY ITEM_TYPE, LANG
UNION ALL SELECT 'broadcast', ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA), COUNT(*), SUM(CHARS), SUM(HAS_TABLE) FROM TMP_GAP_SECTION WHERE F_BROADCAST = 1 GROUP BY ITEM_TYPE, LANG
UNION ALL SELECT 'death', ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA), COUNT(*), SUM(CHARS), SUM(HAS_TABLE) FROM TMP_GAP_SECTION WHERE F_DEATH = 1 GROUP BY ITEM_TYPE, LANG
UNION ALL SELECT 'personal', ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA), COUNT(*), SUM(CHARS), SUM(HAS_TABLE) FROM TMP_GAP_SECTION WHERE F_PERSONAL = 1 GROUP BY ITEM_TYPE, LANG
UNION ALL SELECT 'education', ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA), COUNT(*), SUM(CHARS), SUM(HAS_TABLE) FROM TMP_GAP_SECTION WHERE F_EDUCATION = 1 GROUP BY ITEM_TYPE, LANG
UNION ALL SELECT 'dubbing', ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA), COUNT(*), SUM(CHARS), SUM(HAS_TABLE) FROM TMP_GAP_SECTION WHERE F_DUBBING = 1 GROUP BY ITEM_TYPE, LANG
UNION ALL SELECT 'fiche', ITEM_TYPE, LANG, COUNT(DISTINCT ID_WIKIDATA), COUNT(*), SUM(CHARS), SUM(HAS_TABLE) FROM TMP_GAP_SECTION WHERE F_FICHE = 1 GROUP BY ITEM_TYPE, LANG
ORDER BY FAM, ITEM_TYPE, LANG;

-- Pages of the families compared below, either language.
CREATE TEMPORARY TABLE TMP_GAP_PAGE (
  FAM varchar(12) NOT NULL, ITEM_TYPE varchar(20) NOT NULL, ID_WIKIDATA varchar(50) NOT NULL,
  HAS_EN tinyint NOT NULL, HAS_FR tinyint NOT NULL,
  PRIMARY KEY (FAM, ITEM_TYPE, ID_WIKIDATA)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
INSERT INTO TMP_GAP_PAGE SELECT 'awards', ITEM_TYPE, ID_WIKIDATA, MAX(LANG = 'en'), MAX(LANG = 'fr') FROM TMP_GAP_SECTION WHERE F_AWARDS = 1 GROUP BY ITEM_TYPE, ID_WIKIDATA;
INSERT INTO TMP_GAP_PAGE SELECT 'filming', ITEM_TYPE, ID_WIKIDATA, MAX(LANG = 'en'), MAX(LANG = 'fr') FROM TMP_GAP_SECTION WHERE F_FILMING = 1 GROUP BY ITEM_TYPE, ID_WIKIDATA;
INSERT INTO TMP_GAP_PAGE SELECT 'boxoffice', ITEM_TYPE, ID_WIKIDATA, MAX(LANG = 'en'), MAX(LANG = 'fr') FROM TMP_GAP_SECTION WHERE F_BOXOFFICE = 1 GROUP BY ITEM_TYPE, ID_WIKIDATA;
INSERT INTO TMP_GAP_PAGE SELECT 'death', ITEM_TYPE, ID_WIKIDATA, MAX(LANG = 'en'), MAX(LANG = 'fr') FROM TMP_GAP_SECTION WHERE F_DEATH = 1 GROUP BY ITEM_TYPE, ID_WIKIDATA;

-- 2. Language overlap: pages with the family in English, in French only, in both.
SELECT FAM, ITEM_TYPE, SUM(HAS_EN = 1 AND HAS_FR = 0) AS EN_ONLY, SUM(HAS_EN = 0 AND HAS_FR = 1) AS FR_ONLY, SUM(HAS_EN = 1 AND HAS_FR = 1) AS BOTH_LANGS
FROM TMP_GAP_PAGE GROUP BY FAM, ITEM_TYPE ORDER BY FAM, ITEM_TYPE;

-- 3. Awards: works and persons whose page has an awards section, against the rows held today.
SELECT 'movie' AS ITEM_TYPE, COUNT(*) AS IN_T2S,
       SUM(EXISTS (SELECT 1 FROM T_WC_T2S_MOVIE_AWARD a WHERE a.ID_MOVIE = m.ID_MOVIE)) AS WITH_WIN,
       SUM(EXISTS (SELECT 1 FROM T_WC_T2S_MOVIE_NOMINATION n WHERE n.ID_MOVIE = m.ID_MOVIE)) AS WITH_NOMINATION,
       SUM(NOT EXISTS (SELECT 1 FROM T_WC_T2S_MOVIE_AWARD a WHERE a.ID_MOVIE = m.ID_MOVIE)
           AND NOT EXISTS (SELECT 1 FROM T_WC_T2S_MOVIE_NOMINATION n WHERE n.ID_MOVIE = m.ID_MOVIE)
           AND NOT EXISTS (SELECT 1 FROM T_WC_T2S_PERSON_AWARD pa WHERE pa.ID_MOVIE_FOR = m.ID_MOVIE)) AS WITH_NOTHING
FROM TMP_GAP_PAGE x JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = x.ID_WIKIDATA
WHERE x.FAM = 'awards' AND x.ITEM_TYPE = 'movie'
UNION ALL
SELECT 'serie', COUNT(*),
       SUM(EXISTS (SELECT 1 FROM T_WC_T2S_SERIE_AWARD a WHERE a.ID_SERIE = s.ID_SERIE)),
       SUM(EXISTS (SELECT 1 FROM T_WC_T2S_SERIE_NOMINATION n WHERE n.ID_SERIE = s.ID_SERIE)),
       SUM(NOT EXISTS (SELECT 1 FROM T_WC_T2S_SERIE_AWARD a WHERE a.ID_SERIE = s.ID_SERIE)
           AND NOT EXISTS (SELECT 1 FROM T_WC_T2S_SERIE_NOMINATION n WHERE n.ID_SERIE = s.ID_SERIE)
           AND NOT EXISTS (SELECT 1 FROM T_WC_T2S_PERSON_AWARD pa WHERE pa.ID_SERIE_FOR = s.ID_SERIE))
FROM TMP_GAP_PAGE x JOIN T_WC_T2S_SERIE s ON s.ID_WIKIDATA = x.ID_WIKIDATA
WHERE x.FAM = 'awards' AND x.ITEM_TYPE = 'serie'
UNION ALL
SELECT 'person', COUNT(*),
       SUM(EXISTS (SELECT 1 FROM T_WC_T2S_PERSON_AWARD a WHERE a.ID_PERSON = p.ID_PERSON)),
       SUM(EXISTS (SELECT 1 FROM T_WC_T2S_PERSON_NOMINATION n WHERE n.ID_PERSON = p.ID_PERSON)),
       SUM(NOT EXISTS (SELECT 1 FROM T_WC_T2S_PERSON_AWARD a WHERE a.ID_PERSON = p.ID_PERSON)
           AND NOT EXISTS (SELECT 1 FROM T_WC_T2S_PERSON_NOMINATION n WHERE n.ID_PERSON = p.ID_PERSON))
FROM TMP_GAP_PAGE x JOIN T_WC_T2S_PERSON p ON p.ID_WIKIDATA = x.ID_WIKIDATA
WHERE x.FAM = 'awards' AND x.ITEM_TYPE = 'person';

-- 4. Filming places: works whose page has a filming section, against the filming rows held.
SELECT 'movie' AS ITEM_TYPE, COUNT(*) AS IN_T2S,
       SUM(EXISTS (SELECT 1 FROM T_WC_T2S_MOVIE_LOCATION l WHERE l.ID_MOVIE = m.ID_MOVIE AND l.LOCATION_ROLE = 'filming')) AS WITH_FILMING_PLACE
FROM TMP_GAP_PAGE x JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = x.ID_WIKIDATA
WHERE x.FAM = 'filming' AND x.ITEM_TYPE = 'movie'
UNION ALL
SELECT 'serie', COUNT(*),
       SUM(EXISTS (SELECT 1 FROM T_WC_T2S_SERIE_LOCATION l WHERE l.ID_SERIE = s.ID_SERIE AND l.LOCATION_ROLE = 'filming'))
FROM TMP_GAP_PAGE x JOIN T_WC_T2S_SERIE s ON s.ID_WIKIDATA = x.ID_WIKIDATA
WHERE x.FAM = 'filming' AND x.ITEM_TYPE = 'serie';

-- 5. Box office: movies whose page has a box-office section, against the amounts held.
SELECT COUNT(*) AS MOVIES_IN_T2S,
       SUM(EXISTS (SELECT 1 FROM T_WC_T2S_WORK_FINANCE f WHERE f.ID_WIKIDATA = m.ID_WIKIDATA)) AS WITH_WIKIDATA_AMOUNT,
       SUM(COALESCE(m.REVENUE, 0) > 0) AS WITH_TMDB_REVENUE,
       SUM(NOT EXISTS (SELECT 1 FROM T_WC_T2S_WORK_FINANCE f WHERE f.ID_WIKIDATA = m.ID_WIKIDATA) AND COALESCE(m.REVENUE, 0) = 0) AS WITH_NOTHING
FROM TMP_GAP_PAGE x JOIN T_WC_T2S_MOVIE m ON m.ID_WIKIDATA = x.ID_WIKIDATA
WHERE x.FAM = 'boxoffice' AND x.ITEM_TYPE = 'movie';

-- 6. Cause of death: persons whose page has a death section, against the causes held.
SELECT COUNT(*) AS PERSONS_IN_T2S,
       SUM(EXISTS (SELECT 1 FROM T_WC_T2S_PERSON_DEATH d WHERE d.ID_PERSON = p.ID_PERSON)) AS WITH_CAUSE
FROM TMP_GAP_PAGE x JOIN T_WC_T2S_PERSON p ON p.ID_WIKIDATA = x.ID_WIKIDATA
WHERE x.FAM = 'death' AND x.ITEM_TYPE = 'person';
