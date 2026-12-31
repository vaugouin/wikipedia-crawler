-- Awards and nominations stated in the awards sections of Wikipedia pages (WIKIPEDIA-CRAWLER-037):
-- the staging table. DDL: to be run by Philippe (route 2). It creates one table and changes nothing
-- else; running it twice is harmless (IF NOT EXISTS).
--
--   T_WC_T2S_WIKIPEDIA_AWARD  one row per result as a page states it: the award body, the category,
--                             the recipients, the year, the outcome, and the line or clause that
--                             says so (EVIDENCE, checked to be in the text). Written by awards_run.py
--                             (first run) and by wikipedia_llm_auto.py, task 'awards' (monthly, pages
--                             whose text changed; hashes in T_WC_T2S_WIKIPEDIA_LLM_READ).
--
-- Why a staging table and not T_WC_T2S_MOVIE_AWARD directly: process 44 of tmdb-movie-preprocess
-- rebuilds the award links from Wikidata every night and deletes every row without a Wikidata
-- statement. The rows here keep what the page says, with the names as written; the matched item
-- (AWARD_ID_WIKIDATA, ID_AWARD or ID_NOMINATION) is filled when one of the routes finds it, and
-- tmdb-movie-preprocess carries the matched results into the award tables with their source.
-- Two rows of three name an award we do not hold (festival prizes, critics' circles) or a category
-- the page does not link: they stay here, unmatched, and are not lost.
--
-- RESULT_CODE: won, nominated, other (runner-up, special mention, official selection...);
-- RESULT_TEXT keeps the outcome as the page writes it.
-- MATCH_ROUTE: 'category link' (the link of the category resolves to the item), 'award link' (a
-- prize that is its own category), 'name in family' (the award link is a family we hold and one of
-- its children ends with the category), 'name with body' (one award ends with the category and
-- carries the words of the award body), 'name exact'. NULL when nothing matched.
-- ROW_KEY: SHA-1 of the normalised award, category, outcome and recipients, so that a page read
-- again gives the same key for the same result.

SET NAMES utf8mb4;

CREATE TABLE IF NOT EXISTS `T_WC_T2S_WIKIPEDIA_AWARD` (
  `ID_ROW` int(11) NOT NULL AUTO_INCREMENT,
  `ID_WIKIDATA` varchar(20) NOT NULL COMMENT 'the work or person whose page states the result',
  `ITEM_TYPE` varchar(10) NOT NULL COMMENT 'movie, serie or person',
  `ID_MOVIE` int(11) DEFAULT NULL,
  `ID_SERIE` int(11) DEFAULT NULL,
  `ID_PERSON` int(11) DEFAULT NULL,
  `LANG` varchar(2) NOT NULL COMMENT 'language of the page that gave the row',
  `ROW_KEY` char(40) NOT NULL COMMENT 'SHA-1 of the normalised award, category, outcome and recipients',
  `AWARD_NAME` varchar(300) NOT NULL COMMENT 'body, ceremony or festival, as the page writes it',
  `AWARD_LINK` varchar(300) DEFAULT NULL COMMENT 'title of the Wikipedia page the award is linked to',
  `CATEGORY_NAME` varchar(300) DEFAULT NULL COMMENT 'category or prize, as the page writes it',
  `CATEGORY_LINK` varchar(300) DEFAULT NULL COMMENT 'title of the Wikipedia page the category is linked to',
  `CEREMONY_LINK` varchar(300) DEFAULT NULL COMMENT 'title of the Wikipedia page of the ceremony or edition',
  `AWARD_YEAR` smallint(6) DEFAULT NULL COMMENT 'year of the ceremony or edition, when the page gives it',
  `RECIPIENTS` varchar(1000) DEFAULT NULL COMMENT 'persons or companies named, as written, separated by " ; "; NULL when the work itself is rewarded',
  `RESULT_CODE` varchar(10) NOT NULL COMMENT 'won, nominated, other',
  `RESULT_TEXT` varchar(100) DEFAULT NULL COMMENT 'the outcome as the page writes it',
  `EVIDENCE` text DEFAULT NULL,
  `AWARD_ID_WIKIDATA` varchar(20) DEFAULT NULL COMMENT 'the award item, once matched',
  `CEREMONY_ID_WIKIDATA` varchar(20) DEFAULT NULL,
  `MATCH_ROUTE` varchar(30) DEFAULT NULL,
  `ID_AWARD` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_AWARD, for a win matched to an award we hold',
  `ID_NOMINATION` int(11) DEFAULT NULL COMMENT 'T_WC_T2S_NOMINATION, for a nomination matched to one we hold',
  `DELETED` int(5) DEFAULT NULL,
  `DISPLAY_ORDER` int(5) DEFAULT NULL,
  `ID_CREATOR` int(5) DEFAULT NULL,
  `DAT_CREAT` date DEFAULT NULL,
  `ID_OWNER` int(5) DEFAULT NULL,
  `TIM_UPDATED` datetime DEFAULT NULL,
  `ID_USER_UPDATED` int(5) DEFAULT NULL,
  PRIMARY KEY (`ID_ROW`),
  UNIQUE KEY `UQ_PAGE_LANG_ROW` (`ID_WIKIDATA`,`LANG`,`ROW_KEY`),
  KEY `ID_MOVIE` (`ID_MOVIE`),
  KEY `ID_SERIE` (`ID_SERIE`),
  KEY `ID_PERSON` (`ID_PERSON`),
  KEY `AWARD_ID_WIKIDATA` (`AWARD_ID_WIKIDATA`),
  KEY `ID_AWARD` (`ID_AWARD`),
  KEY `ID_NOMINATION` (`ID_NOMINATION`),
  KEY `RESULT_CODE` (`RESULT_CODE`),
  KEY `TIM_UPDATED` (`TIM_UPDATED`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
