-- Production facts of movies, read by Claude Haiku 5.5 (prompt v3) from the production sections of
-- the English Wikipedia page (lead, production, development, casting, filming).
-- WIKIPEDIA-CRAWLER-032 (casting candidates) and -033 (production events).
-- Creates five tables and fills the two lists. DDL: to be run by Philippe (route 2).
--
--   T_WC_T2S_CASTING_STATUS          the 5 statuses of a casting candidate (code, English and French name)
--   T_WC_T2S_MOVIE_CASTING_CANDIDATE film x person who was in the running for a role and did not play
--                                    it as released, with the role, the status, who took the role
--                                    when the page says so, and the quoted clause
--   T_WC_T2S_PRODUCTION_LABEL        the 12 production events (code, English and French name)
--   T_WC_T2S_MOVIE_PRODUCTION_LABEL  film x event (0 to n per film), with a detail and the quoted clause
--   T_WC_T2S_MOVIE_PRODUCTION_READ   one row per film read, even with no row: the hash of the text
--                                    read, the model and the prompt version
--
-- A row exists only when the page states it in words; the quoted clause (EVIDENCE) was checked to
-- be in the text. No row means "the page does not say", never "no". The person who finally played
-- a role has no candidate row (the credits already say it); TAKEN_BY_* names that person on the
-- candidate's row when the page links the two ("the role went to X instead").
-- Languages: a fact about a film holds whatever the language of the page, so the movie tables keep
-- one row per film and fact, not one per language (the unique keys leave LANG out). LANG says which
-- page gave the row. English is read first and takes precedence; a French page only adds the facts
-- the English one does not state (INSERT IGNORE), and a person already listed for the film under any
-- status is not added again from French. Rerunning one language deletes and rewrites only its own
-- rows (WHERE LANG = ...); an English row then replaces a French one for the same fact. The read
-- table keeps one row per film and language.
-- Recomputing: after a snapshot ingest, a film whose text hash differs from TEXT_HASH (or that has
-- no read row) is read again and its rows in the two movie tables are replaced.
-- Measured on 2026-12-01 (pilot of 699 films, Opus 5.5 judge on 50): 96 % precision, 89 % recall.

CREATE TABLE IF NOT EXISTS `T_WC_T2S_CASTING_STATUS` (
  `ID_CASTING_STATUS` int(11) NOT NULL AUTO_INCREMENT,
  `STATUS_CODE` varchar(20) NOT NULL,
  `STATUS_NAME` varchar(100) DEFAULT NULL,
  `STATUS_NAME_FR` varchar(100) DEFAULT NULL,
  `DESCRIPTION` varchar(500) DEFAULT NULL,
  `CANDIDATE_COUNT` int(11) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_CASTING_STATUS`),
  UNIQUE KEY `STATUS_CODE` (`STATUS_CODE`),
  KEY `DELETED` (`DELETED`),
  KEY `DISPLAY_ORDER` (`DISPLAY_ORDER`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_MOVIE_CASTING_CANDIDATE` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_MOVIE` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_MOVIE.ID_MOVIE, NULL when the Wikipedia page has no movie there',
  `ID_WIKIDATA` varchar(20) NOT NULL COMMENT 'Qid of the film',
  `ID_CASTING_STATUS` int(11) NOT NULL,
  `PERSON_NAME` varchar(200) NOT NULL COMMENT 'name as written on the page',
  `ID_PERSON` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_PERSON.ID_PERSON when resolved',
  `PERSON_ID_WIKIDATA` varchar(20) DEFAULT NULL COMMENT 'Qid of the person, from a link of the page',
  `CHARACTER_NAME` varchar(300) DEFAULT NULL COMMENT 'the role as the page names it (a character, or the lead, the villain); NULL when unnamed',
  `TAKEN_BY_NAME` varchar(200) DEFAULT NULL COMMENT 'who finally played the role, when the page says so in the same passage',
  `TAKEN_BY_ID_PERSON` int(11) DEFAULT NULL,
  `TAKEN_BY_ID_WIKIDATA` varchar(20) DEFAULT NULL,
  `EVIDENCE` text DEFAULT NULL COMMENT 'clause of the page that states the row, word for word',
  `LANG` varchar(2) DEFAULT NULL COMMENT 'language of the page read',
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_WIKIDATA_PERSON_STATUS` (`ID_WIKIDATA`,`PERSON_NAME`(150),`ID_CASTING_STATUS`),
  KEY `ID_MOVIE` (`ID_MOVIE`),
  KEY `ID_PERSON` (`ID_PERSON`),
  KEY `PERSON_ID_WIKIDATA` (`PERSON_ID_WIKIDATA`),
  KEY `ID_CASTING_STATUS` (`ID_CASTING_STATUS`),
  KEY `TAKEN_BY_ID_PERSON` (`TAKEN_BY_ID_PERSON`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_PRODUCTION_LABEL` (
  `ID_PRODUCTION_LABEL` int(11) NOT NULL AUTO_INCREMENT,
  `LABEL_CODE` varchar(40) NOT NULL,
  `LABEL_NAME` varchar(100) DEFAULT NULL,
  `LABEL_NAME_FR` varchar(100) DEFAULT NULL,
  `ID_WIKIDATA` varchar(20) DEFAULT NULL COMMENT 'Qid of the concept, when one exists (filled later, as for the reception labels)',
  `DESCRIPTION` varchar(500) DEFAULT NULL,
  `MOVIE_COUNT` int(11) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_PRODUCTION_LABEL`),
  UNIQUE KEY `LABEL_CODE` (`LABEL_CODE`),
  KEY `ID_WIKIDATA` (`ID_WIKIDATA`),
  KEY `MOVIE_COUNT` (`MOVIE_COUNT`),
  KEY `DELETED` (`DELETED`),
  KEY `DISPLAY_ORDER` (`DISPLAY_ORDER`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_MOVIE_PRODUCTION_LABEL` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_MOVIE` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_MOVIE.ID_MOVIE, NULL when the Wikipedia page has no movie there',
  `ID_WIKIDATA` varchar(20) NOT NULL,
  `ID_PRODUCTION_LABEL` int(11) NOT NULL,
  `DETAIL` varchar(500) DEFAULT NULL COMMENT 'who replaced whom, who was hurt, cause of a halt',
  `EVIDENCE` text DEFAULT NULL COMMENT 'clause of the page that states the event, word for word',
  `LANG` varchar(2) DEFAULT NULL COMMENT 'language of the page read',
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_WIKIDATA_LABEL` (`ID_WIKIDATA`,`ID_PRODUCTION_LABEL`),
  KEY `ID_MOVIE` (`ID_MOVIE`),
  KEY `ID_PRODUCTION_LABEL` (`ID_PRODUCTION_LABEL`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_MOVIE_PRODUCTION_READ` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_MOVIE` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_MOVIE.ID_MOVIE, NULL when the Wikipedia page has no movie there',
  `ID_WIKIDATA` varchar(20) NOT NULL,
  `LANG` varchar(2) NOT NULL COMMENT 'language of the page read',
  `TEXT_HASH` char(64) DEFAULT NULL COMMENT 'SHA-256 of the text sent to the model (lead and production sections)',
  `MODEL` varchar(50) DEFAULT NULL,
  `PROMPT_VERSION` varchar(20) DEFAULT NULL,
  `TIM_READ` datetime DEFAULT NULL,
  `CANDIDATE_COUNT` int(5) DEFAULT NULL,
  `LABEL_COUNT` int(5) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_WIKIDATA_LANG` (`ID_WIKIDATA`,`LANG`),
  KEY `ID_MOVIE` (`ID_MOVIE`),
  KEY `TIM_READ` (`TIM_READ`),
  KEY `DELETED` (`DELETED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO T_WC_T2S_CASTING_STATUS
  (STATUS_CODE, STATUS_NAME, STATUS_NAME_FR, DISPLAY_ORDER, DELETED, DAT_CREAT, TIM_UPDATED, DESCRIPTION) VALUES
  ('offered',    'Offered the role',        'Rôle proposé',             1, 0, CURDATE(), NOW(), 'The role was offered to the person, and the page does not say what came of it.'),
  ('declined',   'Turned the role down',    'A refusé le rôle',         2, 0, CURDATE(), NOW(), 'The person was offered or approached for the role and turned it down.'),
  ('auditioned', 'Auditioned for the role', 'A auditionné pour le rôle', 3, 0, CURDATE(), NOW(), 'The person auditioned, read or screen-tested for the role and did not get it.'),
  ('considered', 'Considered for the role', 'Envisagé pour le rôle',    4, 0, CURDATE(), NOW(), 'The producers or the director considered or wanted the person, or were in talks, and it did not happen.'),
  ('replaced',   'Cast, then replaced',     'Choisi, puis remplacé',    5, 0, CURDATE(), NOW(), 'The person was attached, announced or cast, started or not, and then left, was fired or replaced before release.');

INSERT IGNORE INTO T_WC_T2S_PRODUCTION_LABEL
  (LABEL_CODE, LABEL_NAME, LABEL_NAME_FR, DISPLAY_ORDER, DELETED, DAT_CREAT, TIM_UPDATED, DESCRIPTION) VALUES
  ('reshoots',             'Reshoots',                  'Scènes retournées',             1, 0, CURDATE(), NOW(), 'Scenes were reshot, or additional filming took place after the main shoot. Retakes during the shoot do not count.'),
  ('director_replaced',    'Director replaced',         'Réalisateur remplacé',          2, 0, CURDATE(), NOW(), 'A director left or was fired and another took over; DETAIL says who replaced whom.'),
  ('uncredited_director',  'Uncredited director',       'Réalisateur non crédité',       3, 0, CURDATE(), NOW(), 'Someone directed part of the film without credit, or the credited director did not direct it all.'),
  ('troubled_production',  'Troubled production',       'Tournage chaotique',            4, 0, CURDATE(), NOW(), 'The page calls the production as a whole troubled, difficult or chaotic. A single incident does not count.'),
  ('development_hell',     'Development hell',          'Développement interminable',    5, 0, CURDATE(), NOW(), 'The project spent years in development.'),
  ('production_halted',    'Production halted',         'Tournage interrompu',           6, 0, CURDATE(), NOW(), 'Filming was suspended for a time and then resumed; DETAIL gives the cause (strike, pandemic, funding, illness).'),
  ('accident_on_set',      'Accident on set',           'Accident de tournage',          7, 0, CURDATE(), NOW(), 'A person of the cast or crew was injured during filming; DETAIL says who.'),
  ('death_on_set',         'Death during production',   'Mort pendant le tournage',      8, 0, CURDATE(), NOW(), 'A person of the cast or crew died during production, on set or because of the shoot; DETAIL says who.'),
  ('over_budget',          'Over budget or schedule',   'Dépassement de budget ou de délais', 9, 0, CURDATE(), NOW(), 'The page says the film went over budget or over schedule.'),
  ('improvised_dialogue',  'Improvised dialogue',       'Dialogues improvisés',          10, 0, CURDATE(), NOW(), 'Much of the dialogue, or a notable scene, was improvised.'),
  ('shot_in_sequence',     'Shot in sequence',          'Tourné dans l''ordre chronologique', 11, 0, CURDATE(), NOW(), 'The film was shot in chronological order.'),
  ('practical_effects',    'Practical effects',         'Effets réels, sans images de synthèse', 12, 0, CURDATE(), NOW(), 'The page stresses that effects or stunts were done for real, without computer-generated imagery.');

SELECT ID_CASTING_STATUS, STATUS_CODE, STATUS_NAME_FR FROM T_WC_T2S_CASTING_STATUS ORDER BY DISPLAY_ORDER;
SELECT ID_PRODUCTION_LABEL, LABEL_CODE, LABEL_NAME_FR FROM T_WC_T2S_PRODUCTION_LABEL ORDER BY DISPLAY_ORDER;
