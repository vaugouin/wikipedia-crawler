-- Influence and homage between works (WIKIPEDIA-CRAWLER-034) and versions of a film
-- (WIKIPEDIA-CRAWLER-035), read by Claude Haiku 5.5 from the English movie pages (work_facts_run.py).
-- Creates four tables and fills the two lists. DDL: to be run by Philippe (route 2).
--
--   T_WC_T2S_INFLUENCE_RELATION  the 5 relations (code, English and French name)
--   T_WC_T2S_WORK_INFLUENCE      film -> other film or series, with the relation, the other work as
--                                named by the page and, when resolved, its Qid and T2S id
--   T_WC_T2S_VERSION_TYPE        the 10 version types (code, English and French name)
--   T_WC_T2S_MOVIE_VERSION       film x version, with its runtime and year when the page gives them
--
-- A row exists only when the page states it in words; EVIDENCE is the clause, checked to be in the
-- text. Measured on 2026-12-01 against an Opus 5.5 judge (40 films per family): influence 95 %
-- precision and recall, 74 % of the named works resolved by a link of the page; versions 92 %
-- precision. Resolution of the other work: first a link of the same page whose anchor is the title
-- (TARGET_ID_WIKIDATA), then the movie or series ids from it.
-- The direction is stored as the page states it. "A influenced B" read on A's page and "B was
-- influenced by A" read on B's page are two rows; queries ask both directions (a view can merge them).

CREATE TABLE IF NOT EXISTS `T_WC_T2S_INFLUENCE_RELATION` (
  `ID_INFLUENCE_RELATION` int(11) NOT NULL AUTO_INCREMENT,
  `RELATION_CODE` varchar(20) NOT NULL,
  `RELATION_NAME` varchar(100) DEFAULT NULL,
  `RELATION_NAME_FR` varchar(100) DEFAULT NULL,
  `DESCRIPTION` varchar(500) DEFAULT NULL,
  `ROW_COUNT` int(11) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_INFLUENCE_RELATION`),
  UNIQUE KEY `RELATION_CODE` (`RELATION_CODE`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_WORK_INFLUENCE` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_MOVIE` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_MOVIE.ID_MOVIE of the film whose page states the relation',
  `ID_WIKIDATA` varchar(20) NOT NULL COMMENT 'Qid of that film',
  `ID_INFLUENCE_RELATION` int(11) NOT NULL,
  `TARGET_TITLE` varchar(300) NOT NULL COMMENT 'the other work as the page names it',
  `TARGET_YEAR` smallint(6) DEFAULT NULL,
  `TARGET_KIND` varchar(10) DEFAULT NULL COMMENT 'film or series',
  `TARGET_ID_WIKIDATA` varchar(20) DEFAULT NULL,
  `TARGET_ID_MOVIE` int(11) DEFAULT NULL,
  `TARGET_ID_SERIE` int(11) DEFAULT NULL,
  `EVIDENCE` text DEFAULT NULL,
  `LANG` varchar(2) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_WORK_TARGET_RELATION` (`ID_WIKIDATA`,`TARGET_TITLE`(150),`ID_INFLUENCE_RELATION`),
  KEY `ID_MOVIE` (`ID_MOVIE`),
  KEY `ID_INFLUENCE_RELATION` (`ID_INFLUENCE_RELATION`),
  KEY `TARGET_ID_WIKIDATA` (`TARGET_ID_WIKIDATA`),
  KEY `TARGET_ID_MOVIE` (`TARGET_ID_MOVIE`),
  KEY `TARGET_ID_SERIE` (`TARGET_ID_SERIE`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_VERSION_TYPE` (
  `ID_VERSION_TYPE` int(11) NOT NULL AUTO_INCREMENT,
  `TYPE_CODE` varchar(20) NOT NULL,
  `TYPE_NAME` varchar(100) DEFAULT NULL,
  `TYPE_NAME_FR` varchar(100) DEFAULT NULL,
  `DESCRIPTION` varchar(500) DEFAULT NULL,
  `MOVIE_COUNT` int(11) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_VERSION_TYPE`),
  UNIQUE KEY `TYPE_CODE` (`TYPE_CODE`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_MOVIE_VERSION` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_MOVIE` int(11) DEFAULT NULL,
  `ID_WIKIDATA` varchar(20) NOT NULL,
  `ID_VERSION_TYPE` int(11) NOT NULL,
  `RUNTIME_MINUTES` smallint(6) DEFAULT NULL,
  `VERSION_YEAR` smallint(6) DEFAULT NULL,
  `DETAIL` varchar(500) DEFAULT NULL COMMENT 'where, by whom, what changed',
  `EVIDENCE` text DEFAULT NULL,
  `LANG` varchar(2) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  KEY `ID_MOVIE` (`ID_MOVIE`),
  KEY `ID_WIKIDATA` (`ID_WIKIDATA`),
  KEY `ID_VERSION_TYPE` (`ID_VERSION_TYPE`),
  KEY `RUNTIME_MINUTES` (`RUNTIME_MINUTES`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO T_WC_T2S_INFLUENCE_RELATION
  (RELATION_CODE, RELATION_NAME, RELATION_NAME_FR, DISPLAY_ORDER, DELETED, DAT_CREAT, TIM_UPDATED, DESCRIPTION) VALUES
  ('influenced_by', 'Influenced by',  'Influencé par',     1, 0, CURDATE(), NOW(), 'The page says this film was influenced or inspired by the other work.'),
  ('influenced',    'Influenced',     'A influencé',       2, 0, CURDATE(), NOW(), 'The page says the other work was influenced or inspired by this film.'),
  ('homage_to',     'Homage to',      'Hommage à',         3, 0, CURDATE(), NOW(), 'The page says this film pays homage or tribute to the other work.'),
  ('parody_of',     'Parody of',      'Parodie de',        4, 0, CURDATE(), NOW(), 'The page says this film parodies or spoofs the other work.'),
  ('references',    'References',     'Fait référence à',  5, 0, CURDATE(), NOW(), 'The page says this film references, quotes or alludes to the other work, short of homage.');

INSERT IGNORE INTO T_WC_T2S_VERSION_TYPE
  (TYPE_CODE, TYPE_NAME, TYPE_NAME_FR, DISPLAY_ORDER, DELETED, DAT_CREAT, TIM_UPDATED, DESCRIPTION) VALUES
  ('theatrical',       'Theatrical cut',     'Version cinéma',         1, 0, CURDATE(), NOW(), 'The cinema cut, when the page contrasts it with another version.'),
  ('directors_cut',    'Director''s cut',    'Version du réalisateur', 2, 0, CURDATE(), NOW(), 'A cut by or for the director.'),
  ('extended',         'Extended cut',       'Version longue',         3, 0, CURDATE(), NOW(), 'A longer version.'),
  ('unrated',          'Unrated cut',        'Version non censurée',   4, 0, CURDATE(), NOW(), 'A version released without a rating.'),
  ('censored',         'Censored cut',       'Version censurée',       5, 0, CURDATE(), NOW(), 'A version cut because of censors or a rating board.'),
  ('restored',         'Restoration',        'Version restaurée',      6, 0, CURDATE(), NOW(), 'A restoration or remaster (4K, HDR).'),
  ('alternate_ending', 'Alternate ending',   'Fin alternative',        7, 0, CURDATE(), NOW(), 'A version with another ending.'),
  ('television',       'Television version', 'Version télévisée',      8, 0, CURDATE(), NOW(), 'A version edited for broadcast.'),
  ('colorized',        'Colorized version',  'Version colorisée',      9, 0, CURDATE(), NOW(), 'A colorized version of a black-and-white film.'),
  ('re_edited',        'Re-edited version',  'Version remontée',       10, 0, CURDATE(), NOW(), 'Any other re-edit: another country''s cut, a special edition, a segment released on its own.');

SELECT ID_INFLUENCE_RELATION, RELATION_CODE FROM T_WC_T2S_INFLUENCE_RELATION ORDER BY DISPLAY_ORDER;
SELECT ID_VERSION_TYPE, TYPE_CODE FROM T_WC_T2S_VERSION_TYPE ORDER BY DISPLAY_ORDER;
