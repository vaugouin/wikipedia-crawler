-- Filming places, causes of death and awards of persons read by Claude in the Wikipedia sections
-- (section_facts_run.py). DDL: to be run by Philippe (route 2). Two staging tables are created, three
-- columns are added to the awards staging table, and a SOURCE column to two link tables (run it while
-- tmdb-movie-preprocess is idle: process 72 swaps the series table at its end), which every
-- row already there takes as 'wikidata'. Running it twice is harmless (IF NOT EXISTS).
--
--   T_WC_T2S_WIKIPEDIA_PLACE  one row per filming place a page states. PLACE_ID_WIKIDATA is the item of
--                             the page's own link; LOCATION_ID_WIKIDATA the place held in T2S that the row
--                             gives, by MATCH_ROUTE: 'link', 'name' (the article that bears the name),
--                             'within link' or 'within name' (the place itself is not held, the larger
--                             place the text puts it in is).
--   T_WC_T2S_WIKIPEDIA_DEATH  one row per cause or manner of death a page states. DEATH_ID_WIKIDATA is
--                             the entry of T_WC_T2S_DEATH picked in the closed list, DEATH_SOURCE its
--                             property: P509 (cause) or P1196 (manner).
--   T_WC_T2S_WIKIPEDIA_AWARD  takes the rows of persons (ITEM_TYPE 'person'), with the work the prize
--                             was for. ID_MOVIE or ID_SERIE is then that work.
--
-- The staging tables keep the page's own words; tmdb-movie-preprocess carries the matched rows into the
-- T2S link tables with SOURCE = 'wikipedia'. Written there directly, they would be deleted the next
-- night: those tables are rebuilt from Wikidata.

SET NAMES utf8mb4;

ALTER TABLE `T_WC_T2S_WIKIPEDIA_AWARD`
  ADD COLUMN IF NOT EXISTS `WORK_NAME` varchar(300) DEFAULT NULL COMMENT 'person pages: the work the prize was for, as written' AFTER `RECIPIENTS`,
  ADD COLUMN IF NOT EXISTS `WORK_LINK` varchar(300) DEFAULT NULL COMMENT 'title of the Wikipedia page the work is linked to' AFTER `WORK_NAME`,
  ADD COLUMN IF NOT EXISTS `WORK_ID_WIKIDATA` varchar(20) DEFAULT NULL COMMENT 'item of that page' AFTER `WORK_LINK`,
  ADD KEY IF NOT EXISTS `WORK_ID_WIKIDATA` (`WORK_ID_WIKIDATA`);

CREATE TABLE IF NOT EXISTS `T_WC_T2S_WIKIPEDIA_PLACE` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_WIKIDATA` varchar(50) NOT NULL COMMENT 'the work whose page states the place',
  `ITEM_TYPE` varchar(10) NOT NULL COMMENT 'movie or serie',
  `LANG` varchar(2) NOT NULL COMMENT 'language of the page that gave the row',
  `ROW_KEY` char(40) NOT NULL COMMENT 'SHA-1 of the normalised place and larger place',
  `PLACE_NAME` varchar(300) NOT NULL COMMENT 'the place as the page writes it',
  `PLACE_LINK` varchar(300) DEFAULT NULL COMMENT 'title of the Wikipedia page the place is linked to',
  `WITHIN_NAME` varchar(300) DEFAULT NULL COMMENT 'the larger place the text puts it in',
  `WITHIN_LINK` varchar(300) DEFAULT NULL,
  `PLACE_KIND` varchar(10) NOT NULL COMMENT 'location or studio',
  `EVIDENCE` text DEFAULT NULL,
  `PLACE_ID_WIKIDATA` varchar(20) DEFAULT NULL COMMENT 'item of the page the place is linked to, held in T2S or not',
  `LOCATION_ID_WIKIDATA` varchar(20) DEFAULT NULL COMMENT 'item of the T_WC_T2S_LOCATION row, once matched',
  `MATCH_ROUTE` varchar(30) DEFAULT NULL,
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_PAGE_LANG_ROW` (`ID_WIKIDATA`,`LANG`,`ROW_KEY`),
  KEY `LOCATION_ID_WIKIDATA` (`LOCATION_ID_WIKIDATA`),
  KEY `PLACE_ID_WIKIDATA` (`PLACE_ID_WIKIDATA`),
  KEY `TIM_UPDATED` (`TIM_UPDATED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_WIKIPEDIA_DEATH` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_WIKIDATA` varchar(50) NOT NULL COMMENT 'the person whose page states the cause',
  `ITEM_TYPE` varchar(10) NOT NULL COMMENT 'person',
  `LANG` varchar(2) NOT NULL COMMENT 'language of the page that gave the row',
  `ROW_KEY` char(40) NOT NULL COMMENT 'SHA-1 of the entry of the closed list, else of the cause as written',
  `CAUSE_NAME` varchar(300) NOT NULL COMMENT 'the cause as the page writes it',
  `CAUSE_LINK` varchar(300) DEFAULT NULL COMMENT 'title of the Wikipedia page the cause is linked to',
  `CAUSE_LINK_ID_WIKIDATA` varchar(20) DEFAULT NULL,
  `EVIDENCE` text DEFAULT NULL,
  `DEATH_ID_WIKIDATA` varchar(20) DEFAULT NULL COMMENT 'item of the T_WC_T2S_DEATH row, NULL when no entry fits',
  `DEATH_SOURCE` varchar(20) DEFAULT NULL COMMENT 'P509 or P1196, as T_WC_T2S_DEATH.DEATH_SOURCE',
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_PAGE_LANG_ROW` (`ID_WIKIDATA`,`LANG`,`ROW_KEY`),
  KEY `DEATH_ID_WIKIDATA` (`DEATH_ID_WIKIDATA`,`DEATH_SOURCE`),
  KEY `TIM_UPDATED` (`TIM_UPDATED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

ALTER TABLE `T_WC_T2S_SERIE_LOCATION`
  ADD COLUMN IF NOT EXISTS `SOURCE` varchar(20) NOT NULL DEFAULT 'wikidata' COMMENT 'wikidata: P840 or P915 of the series. wikipedia: filming place read by Claude (T_WC_T2S_WIKIPEDIA_PLACE)',
  ADD KEY IF NOT EXISTS `SOURCE` (`SOURCE`);

ALTER TABLE `T_WC_T2S_PERSON_DEATH`
  ADD COLUMN IF NOT EXISTS `SOURCE` varchar(20) NOT NULL DEFAULT 'wikidata' COMMENT 'wikidata: P509 or P1196 of the person. wikipedia: cause read by Claude (T_WC_T2S_WIKIPEDIA_DEATH)',
  ADD KEY IF NOT EXISTS `SOURCE` (`SOURCE`);

SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE() AND ((TABLE_NAME IN ('T_WC_T2S_SERIE_LOCATION', 'T_WC_T2S_PERSON_DEATH') AND COLUMN_NAME = 'SOURCE')
   OR (TABLE_NAME = 'T_WC_T2S_WIKIPEDIA_AWARD' AND COLUMN_NAME LIKE 'WORK%')
   OR (TABLE_NAME IN ('T_WC_T2S_WIKIPEDIA_PLACE', 'T_WC_T2S_WIKIPEDIA_DEATH') AND COLUMN_NAME = 'ID_ROW'))
ORDER BY TABLE_NAME, COLUMN_NAME;
