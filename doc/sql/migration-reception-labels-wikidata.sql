-- Links the critical reception labels to Wikidata, like T_WC_T2S_TECHNICAL, so that the Wikipedia
-- crawler fetches their article (family "reception", process 225) and the reception page of the
-- front shows the Wikidata properties and the Wikipedia sections of the concept.
-- DDL and writes on a T2S table: to be run by Philippe.
--
-- A label gets a Qid only when an item names the same concept. The five verdicts at release,
-- "divided the critics" and "reappraised over time" have none (the nearest item, film criticism
-- Q4482, would show the same article on seven pages that mean different things): they stay NULL.
-- Qids checked on 2026-11-28 through the sitelinks of the English Wikipedia articles.

ALTER TABLE T_WC_T2S_RECEPTION_LABEL
  ADD COLUMN ID_WIKIDATA varchar(20) DEFAULT NULL AFTER LABEL_CODE,
  ADD COLUMN WIKIPEDIA_IMAGE_PATH varchar(500) DEFAULT NULL COMMENT 'lead image of the Wikipedia article, written by the Wikipedia crawler' AFTER DESCRIPTION,
  ADD KEY ID_WIKIDATA (ID_WIKIDATA);

UPDATE T_WC_T2S_RECEPTION_LABEL SET TIM_UPDATED = NOW(), ID_WIKIDATA = CASE LABEL_CODE
    WHEN 'box_office_hit'    THEN 'Q505119'     -- blockbuster (entertainment)
    WHEN 'box_office_bomb'   THEN 'Q2165644'    -- box-office bomb
    WHEN 'box_office_record' THEN 'Q392108'     -- list of highest-grossing films
    WHEN 'cult'              THEN 'Q219557'     -- cult film
    WHEN 'notoriously_bad'   THEN 'Q137399966'  -- lists of films considered the worst
    WHEN 'controversial'     THEN 'Q1255828'    -- controversy
    WHEN 'banned'            THEN 'Q376479'     -- list of banned films
    WHEN 'censored'          THEN 'Q449150'     -- film censorship
    ELSE NULL END;

-- What already exists for these Qids: the Wikipedia pages (another family may have fetched them
-- already, which the crawler's exclusion chain respects) and the Wikidata V2 statements.
SELECT r.LABEL_CODE, r.ID_WIKIDATA,
       (SELECT GROUP_CONCAT(CONCAT(p.LANG, ':', p.ITEM_TYPE, ':', p.PAGE_EXISTS) ORDER BY p.LANG SEPARATOR ' ')
          FROM T_WC_WIKIPEDIA_PAGE_LANG p WHERE p.ID_WIKIDATA = r.ID_WIKIDATA) AS WIKIPEDIA_PAGES,
       (SELECT COUNT(*) FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s WHERE s.ID_WIKIDATA = r.ID_WIKIDATA) AS SECTIONS,
       (SELECT COUNT(*) FROM T_WC_WIKIDATA_STATEMENT w WHERE w.ID_WIKIDATA = r.ID_WIKIDATA AND w.DELETED = 0) AS V2_STATEMENTS,
       (SELECT COUNT(*) FROM T_WC_WIKIDATA_ITEM_V1 i WHERE i.ID_WIKIDATA = r.ID_WIKIDATA) AS IN_ITEM_V1
FROM T_WC_T2S_RECEPTION_LABEL r
ORDER BY r.DISPLAY_ORDER;
