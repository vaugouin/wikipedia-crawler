-- Critical reception labels of movies, read by Claude Haiku 5.5 from the English Wikipedia page
-- (lead, reception, box office, legacy, controversy and censorship sections).
-- Creates three tables and fills the label list. DDL: to be run by Philippe.
--
--   T_WC_T2S_RECEPTION_LABEL        the 15 labels (code, English and French name, group, scale)
--   T_WC_T2S_MOVIE_RECEPTION_LABEL  film x label (0 to n per film), with the quoted sentence
--   T_WC_T2S_MOVIE_RECEPTION        one row per film read, even with no label: the hash of the
--                                   text that was read, the scores copied from it, the verdict
--
-- A label exists only when the page states it in words; the quoted sentence (EVIDENCE) was
-- checked to be in the text. No label means "the page does not say", never "no".
-- Recomputing: after a snapshot ingest, a film whose text hash differs from TEXT_HASH (or that
-- has no row here) is read again and its rows in the two movie tables are replaced; a page
-- removed from Wikipedia (PAGE_EXISTS = 0) loses them.

CREATE TABLE IF NOT EXISTS `T_WC_T2S_RECEPTION_LABEL` (
  `ID_RECEPTION_LABEL` int(11) NOT NULL AUTO_INCREMENT,
  `LABEL_CODE` varchar(40) NOT NULL,
  `LABEL_NAME` varchar(100) DEFAULT NULL,
  `LABEL_NAME_FR` varchar(100) DEFAULT NULL,
  `LABEL_GROUP` varchar(20) DEFAULT NULL COMMENT 'critics, box_office, legacy, event',
  `SCALE_VALUE` tinyint(4) DEFAULT NULL COMMENT 'critics at release: 1 panned, 2 negative, 3 mixed, 4 positive, 5 acclaimed; NULL for the other labels',
  `DESCRIPTION` varchar(500) DEFAULT NULL,
  `MOVIE_COUNT` int(11) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_RECEPTION_LABEL`),
  UNIQUE KEY `LABEL_CODE` (`LABEL_CODE`),
  KEY `LABEL_GROUP` (`LABEL_GROUP`),
  KEY `SCALE_VALUE` (`SCALE_VALUE`),
  KEY `MOVIE_COUNT` (`MOVIE_COUNT`),
  KEY `DELETED` (`DELETED`),
  KEY `DISPLAY_ORDER` (`DISPLAY_ORDER`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_MOVIE_RECEPTION_LABEL` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_MOVIE` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_MOVIE.ID_MOVIE, NULL when the Wikipedia page has no movie there',
  `ID_WIKIDATA` varchar(20) NOT NULL,
  `ID_RECEPTION_LABEL` int(11) NOT NULL,
  `DETAIL` varchar(500) DEFAULT NULL COMMENT 'scope of a record or of a verdict, reason of a controversy, countries of a ban or of cuts',
  `EVIDENCE` text DEFAULT NULL COMMENT 'sentence of the page that states the label, word for word',
  `LANG` varchar(2) DEFAULT NULL COMMENT 'language of the page read',
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_WIKIDATA_LABEL` (`ID_WIKIDATA`,`ID_RECEPTION_LABEL`),
  KEY `ID_MOVIE` (`ID_MOVIE`),
  KEY `ID_RECEPTION_LABEL` (`ID_RECEPTION_LABEL`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_MOVIE_RECEPTION` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_MOVIE` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_MOVIE.ID_MOVIE, NULL when the Wikipedia page has no movie there',
  `ID_WIKIDATA` varchar(20) NOT NULL,
  `LANG` varchar(2) NOT NULL COMMENT 'language of the page read',
  `TEXT_HASH` char(64) DEFAULT NULL COMMENT 'SHA-256 of the text read, as built by extract-reception-labels-text.sql',
  `MODEL` varchar(50) DEFAULT NULL,
  `PROMPT_VERSION` varchar(20) DEFAULT NULL,
  `TIM_LABELED` datetime DEFAULT NULL,
  `LABEL_COUNT` int(5) DEFAULT NULL,
  `CRITICS_SCALE` tinyint(4) DEFAULT NULL COMMENT 'critics at release as worded by the page: 1 panned to 5 acclaimed, NULL when not stated',
  `ROTTEN_TOMATOES_PCT` tinyint(4) unsigned DEFAULT NULL COMMENT 'as quoted by the page, at the date the page was written',
  `ROTTEN_TOMATOES_REVIEWS` int(11) DEFAULT NULL,
  `METACRITIC_SCORE` tinyint(4) unsigned DEFAULT NULL,
  `CINEMASCORE` varchar(2) DEFAULT NULL COMMENT 'A+ to F',
  `DELETED` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_WIKIDATA_LANG` (`ID_WIKIDATA`,`LANG`),
  KEY `ID_MOVIE` (`ID_MOVIE`),
  KEY `CRITICS_SCALE` (`CRITICS_SCALE`),
  KEY `ROTTEN_TOMATOES_PCT` (`ROTTEN_TOMATOES_PCT`),
  KEY `METACRITIC_SCORE` (`METACRITIC_SCORE`),
  KEY `CINEMASCORE` (`CINEMASCORE`),
  KEY `TIM_LABELED` (`TIM_LABELED`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO T_WC_T2S_RECEPTION_LABEL
  (LABEL_CODE, LABEL_NAME, LABEL_NAME_FR, LABEL_GROUP, SCALE_VALUE, DISPLAY_ORDER, DELETED, DAT_CREAT, TIM_UPDATED, DESCRIPTION) VALUES
  ('critics_panned',    'Panned by critics',     'Éreinté par la critique',      'critics', 1, 1, 0, CURDATE(), NOW(), 'The page says the film was panned or got overwhelmingly negative reviews at its release.'),
  ('critics_negative',  'Negative reviews',      'Critiques négatives',          'critics', 2, 2, 0, CURDATE(), NOW(), 'The page says the film received negative reviews at its release.'),
  ('critics_mixed',     'Mixed reviews',         'Critiques mitigées',           'critics', 3, 3, 0, CURDATE(), NOW(), 'The page says the film received mixed reviews at its release.'),
  ('critics_positive',  'Positive reviews',      'Critiques positives',          'critics', 4, 4, 0, CURDATE(), NOW(), 'The page says the film received positive reviews at its release.'),
  ('critics_acclaimed', 'Critically acclaimed',  'Acclamé par la critique',      'critics', 5, 5, 0, CURDATE(), NOW(), 'The page says the film received critical acclaim at its release.'),
  ('critics_polarized', 'Divided the critics',   'A divisé la critique',         'critics', NULL, 6, 0, CURDATE(), NOW(), 'The page says the critics were divided or the film polarized them. Can come with one of the five verdicts.'),
  ('box_office_hit',    'Box office hit',        'Succès au box-office',         'box_office', NULL, 7, 0, CURDATE(), NOW(), 'The page calls the film a commercial success, a hit or a blockbuster. Never derived from the figures.'),
  ('box_office_bomb',   'Box office bomb',       'Échec au box-office',          'box_office', NULL, 8, 0, CURDATE(), NOW(), 'The page calls the film a box office bomb, flop, failure or disappointment. Never derived from the figures.'),
  ('box_office_record', 'Box office record',     'Record au box-office',         'box_office', NULL, 9, 0, CURDATE(), NOW(), 'The page says the film was the highest-grossing film of something or broke a named record; DETAIL gives the scope.'),
  ('cult',              'Cult film',             'Film culte',                   'legacy', NULL, 10, 0, CURDATE(), NOW(), 'The page says the film has a cult following or became a cult film.'),
  ('notoriously_bad',   'Notoriously bad',       'Réputé parmi les pires films', 'legacy', NULL, 11, 0, CURDATE(), NOW(), 'The page says the film is considered one of the worst ever made, or so bad it is good.'),
  ('reappraised',       'Reappraised over time', 'Réévalué avec le temps',       'legacy', NULL, 12, 0, CURDATE(), NOW(), 'The page says the reputation of the film improved with time compared with its first reception.'),
  ('controversial',     'Controversial',         'A fait polémique',             'event', NULL, 13, 0, CURDATE(), NOW(), 'The film caused a public controversy, protests, a boycott or a legal dispute; DETAIL gives the reason (violence, sex, religion, politics, race, history, production, legal, other).'),
  ('banned',            'Banned',                'Interdit',                     'event', NULL, 14, 0, CURDATE(), NOW(), 'The page says the film was banned or refused a release somewhere; DETAIL lists the countries.'),
  ('censored',          'Censored',              'Censuré',                      'event', NULL, 15, 0, CURDATE(), NOW(), 'The page says censors or a ratings board required cuts or changes; DETAIL lists the countries.');

SELECT ID_RECEPTION_LABEL, LABEL_CODE, LABEL_NAME_FR, LABEL_GROUP, SCALE_VALUE FROM T_WC_T2S_RECEPTION_LABEL ORDER BY DISPLAY_ORDER;
