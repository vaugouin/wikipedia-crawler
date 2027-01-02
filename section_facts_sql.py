"""Writes the export queries of section_facts_run.py: the text of the Wikipedia sections that state
the awards of a person, the filming places of a movie or series, and the cause of a person's death,
with the links of those sections (the link of an award or of a place gives its Wikidata item).

    uv run --no-project python section_facts_sql.py      # doc/sql/export-section-facts-<name>.sql

Same shape as the awards exports of movies and series (doc/sql/export-awards-text-*.sql): rows of
the family letter are the lead and the sections, base64 in pieces of 2,000 characters; rows L<letter>
are the links. Only pages of a work or person held in T2S are exported: nothing else can use the rows.
Changing a title pattern or a cut here changes the text sent to the model, hence every TEXT_HASH.
"""

import os

AWARDS = ("accolade|award|nomination|honou?rs|prizes?|recognition|distinction|r[ée]compense|palmar[èe]s|d[ée]coration|(^| )prix"
          "|s[ée]lections?$")
FILMING = "filming|principal photography|shooting|locations?$|tournage"
DEATH = "death|illness|(^| )mort|d[ée]c[èe]s|maladie|derni[èe]res ann[ée]es|later (life|years)"

# letter: (name, item type, language, title pattern, number of chunks, lead cut, section cut)
EXPORTS = {
    "P": ("awards-person-en", "person", "en", AWARDS, 6, 2000, 30000),
    "R": ("awards-person-fr", "person", "fr", AWARDS, 4, 2000, 30000),
    "A": ("filming-movie-en", "movie", "en", FILMING, 1, 1500, 14000),
    "B": ("filming-movie-fr", "movie", "fr", FILMING, 1, 1500, 14000),
    "G": ("filming-serie-en", "serie", "en", FILMING, 1, 1500, 14000),
    "H": ("filming-serie-fr", "serie", "fr", FILMING, 1, 1500, 14000),
    "D": ("death-person-en", "person", "en", DEATH, 2, 2000, 14000),
    "E": ("death-person-fr", "person", "fr", DEATH, 1, 2000, 14000),
}
TABLE = {"person": "T_WC_T2S_PERSON", "movie": "T_WC_T2S_MOVIE", "serie": "T_WC_T2S_SERIE"}
DIGITS = " UNION ALL ".join(f"SELECT {n}{' AS N' if n == 0 else ''}" for n in range(10))

QUERY = """-- Text and links of the sections for section_facts_run.py, family {letter}: {name}, chunk {k} of {chunks}
-- (CRC32 of the Qid modulo {chunks} = {k}). Written by section_facts_sql.py. Read-only.

CREATE TEMPORARY TABLE TMP_SEC (
  ID_WIKIDATA varchar(50) NOT NULL,
  DISPLAY_ORDER int NOT NULL,
  PRIMARY KEY (ID_WIKIDATA, DISPLAY_ORDER)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO TMP_SEC
SELECT s.ID_WIKIDATA, s.DISPLAY_ORDER FROM T_WC_WIKIPEDIA_PAGE_LANG_SECTION s
WHERE COALESCE(s.DELETED, 0) = 0 AND s.ITEM_TYPE = '{item_type}' AND s.LANG = '{lang}' AND s.DISPLAY_ORDER > 1
  AND CRC32(s.ID_WIKIDATA) % {chunks} = {k}
  AND LOWER(s.TITLE) REGEXP '{pattern}'
  AND EXISTS (SELECT 1 FROM {table} t WHERE t.ID_WIKIDATA = s.ID_WIKIDATA);
{extra}
SELECT COUNT(DISTINCT ID_WIKIDATA) AS PAGES, COUNT(*) AS SECTIONS FROM TMP_SEC;

SELECT '{letter}' AS SAMPLE, s.ID_WIKIDATA AS Q, s.DISPLAY_ORDER AS O, n.N,
       IF(n.N = 0, REPLACE(TO_BASE64(s.TITLE), CHAR(10), ''), '') AS T,
       SUBSTRING(s.B, n.N * 2000 + 1, 2000) AS C
FROM (
    SELECT p.ID_WIKIDATA, p.DISPLAY_ORDER, p.TITLE,
           REPLACE(TO_BASE64(LEFT(COALESCE(p.CONTENT_MD, p.CONTENT), IF(p.DISPLAY_ORDER = 1, {lead}, {cut}))), CHAR(10), '') AS B
    FROM (SELECT DISTINCT ID_WIKIDATA FROM TMP_SEC) x
    JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION p ON p.ID_WIKIDATA = x.ID_WIKIDATA AND p.LANG = '{lang}'
    LEFT JOIN TMP_SEC t ON t.ID_WIKIDATA = p.ID_WIKIDATA AND t.DISPLAY_ORDER = p.DISPLAY_ORDER
    WHERE COALESCE(p.DELETED, 0) = 0 AND (p.DISPLAY_ORDER = 1 OR t.ID_WIKIDATA IS NOT NULL)
) s
JOIN (SELECT a.N + 10 * b.N AS N FROM ({digits}) a JOIN ({digits}) b) n
  ON n.N * 2000 < LENGTH(s.B)
ORDER BY Q, O, N;

SELECT 'L{letter}' AS K, x.ID_WIKIDATA AS Q,
       REPLACE(TO_BASE64(l.TARGET_TITLE), CHAR(10), '') AS TARGET,
       REPLACE(TO_BASE64(COALESCE(l.TARGET_FINAL_TITLE, '')), CHAR(10), '') AS FINAL,
       l.TARGET_ID_WIKIDATA AS ITEM
FROM TMP_SEC x
JOIN T_WC_WIKIPEDIA_PAGE_LANG_LINK l ON l.ID_WIKIDATA = x.ID_WIKIDATA AND l.LANG = '{lang}' AND l.SECTION_DISPLAY_ORDER = x.DISPLAY_ORDER
WHERE l.TARGET_ID_WIKIDATA IS NOT NULL AND l.TARGET_ID_WIKIDATA <> '' AND COALESCE(l.DELETED, 0) = 0
GROUP BY x.ID_WIKIDATA, l.TARGET_TITLE, l.TARGET_FINAL_TITLE, l.TARGET_ID_WIKIDATA
ORDER BY Q;
"""

# A cause of death is one fact that both pages repeat: French is read only where the English page has
# no such section. Awards and filming places differ between the two pages and are read in both.
ENGLISH_FIRST = """
DELETE x FROM TMP_SEC x
JOIN T_WC_WIKIPEDIA_PAGE_LANG_SECTION s ON s.ID_WIKIDATA = x.ID_WIKIDATA AND s.LANG = 'en' AND s.DISPLAY_ORDER > 1
WHERE COALESCE(s.DELETED, 0) = 0 AND LOWER(s.TITLE) REGEXP '{pattern}';
"""


def main():
    for letter, (name, item_type, lang, pattern, chunks, lead, cut) in EXPORTS.items():
        extra = ENGLISH_FIRST.format(pattern=pattern) if letter == "E" else ""
        for k in range(chunks):
            path = os.path.join("doc", "sql", f"export-section-facts-{name}-{k}.sql")
            with open(path, "w", encoding="utf-8", newline="\n") as out:
                out.write(QUERY.format(letter=letter, name=name, item_type=item_type, lang=lang, pattern=pattern, chunks=chunks,
                                       k=k, lead=lead, cut=cut, table=TABLE[item_type], digits=DIGITS, extra=extra))
            print(path)


if __name__ == "__main__":
    main()
