-- Live Wikipedia page rows by title namespace prefix (text before the first ":" when it has
-- one), per language. The monthly snapshot holds only namespace 0, so a page in another
-- namespace (Category:, Catégorie:, Portal:, ...) is absent from it without being removed.
-- Prefixes with fewer than 20 rows are grouped as "(other prefix)". Read-only.

SELECT LANG, PREFIX, COUNT(*) AS PAGES
FROM (
    SELECT LANG,
           CASE WHEN LOCATE(':', WIKIPEDIA_PAGE_TITLE) > 0
                THEN SUBSTRING_INDEX(WIKIPEDIA_PAGE_TITLE, ':', 1)
                ELSE '(none)' END AS PREFIX
    FROM T_WC_WIKIPEDIA_PAGE_LANG
    WHERE LANG IN ('en', 'fr') AND (PAGE_EXISTS IS NULL OR PAGE_EXISTS <> 0)
) T
GROUP BY LANG, PREFIX
HAVING COUNT(*) >= 20
ORDER BY LANG, PAGES DESC;
