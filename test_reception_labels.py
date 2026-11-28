"""Tests for the critical reception labels, without a database and without the API.

    uv run --with anthropic python test_reception_labels.py
"""

import reception_labels as rl

LEAD = "Infobox\n\n- Directed by: X\n- Budget: $1 million\n\n*Zone* is a 1999 film. It became a [cult classic](Cult_film)."
RECEPTION = "The film received mixed reviews."


def raw(lead=LEAD, reception=RECEPTION):
    return f"## Intro\n{lead}\n\n## Reception - Critical response\n{reception}"


def test_text_drops_infobox_and_link_targets():
    text = rl.build_text(raw())
    assert text == "## Lead\nZone is a 1999 film. It became a cult classic.\n\n## Reception - Critical response\n" + RECEPTION, text


def test_hash_moves_only_with_the_text_sent():
    h = rl.text_hash(rl.build_text(raw()))
    # The infobox and a link target are not sent: editing them must not cost a new reading.
    assert rl.text_hash(rl.build_text(raw(lead=LEAD.replace("$1 million", "$2 million")))) == h
    assert rl.text_hash(rl.build_text(raw(lead=LEAD.replace("(Cult_film)", "(Cult_following)")))) == h
    assert rl.text_hash(rl.build_text(raw(reception="The film received positive reviews."))) != h
    assert rl.text_hash(rl.build_text(raw(lead=LEAD.replace("1999", "1998")))) != h


def test_checked_keeps_quoted_labels_and_one_verdict():
    text = rl.build_text(raw())
    answer = {"labels": [
        {"code": "critics_mixed", "detail": "", "quote": "The film received mixed reviews."},
        {"code": "critics_positive", "detail": "", "quote": "The film received mixed reviews."},   # second verdict
        {"code": "cult", "detail": "", "quote": "It became a  cult classic"},                      # spacing differs
        {"code": "banned", "detail": "Ireland", "quote": "It was banned in Ireland."},              # not in the text
        {"code": "reputation_declined", "detail": "", "quote": "Zone is a 1999 film."}],            # label not loaded
        "rotten_tomatoes_pct": 450, "rotten_tomatoes_reviews": 12, "metacritic_score": None, "cinemascore": "Z"}
    kept, scale, dropped, scores = rl.checked(text, answer)
    assert sorted(kept) == ["critics_mixed", "cult"] and scale == 3 and dropped == 3, (kept, scale, dropped)
    assert scores == (None, 12, None, None), scores


class Cur:
    def __init__(self, rows):
        self.rows, self.prefix = rows, None

    def execute(self, s, params=None):
        self.prefix = params[0].rstrip("%")

    def fetchall(self):
        return [r for r in self.rows if r["ID_WIKIDATA"].startswith(self.prefix)]


def test_db_films_reads_lead_and_reception_sections_only():
    def row(q, o, t, c):
        return {"ID_WIKIDATA": q, "DISPLAY_ORDER": o, "TITLE": t, "C": c}
    rows = [row("Q123", 1, "Intro", LEAD), row("Q123", 2, "Plot", "A long plot."),
            row("Q123", 5, "Reception - Critical response", RECEPTION), row("Q123", 6, "Controversy", "It caused protests."),
            row("Q124", 1, "Intro", "Another film."), row("Q124", 2, "Plot", "Its plot."),      # no reception section
            row("Q990", 1, "Intro", "Third film."), row("Q990", 3, "Controversies", "Protests."),  # controversy alone
            row("Q991", 1, "Intro", "Fourth film."), row("Q991", 4, "Box office", "It was a hit.")]
    films = dict(rl.db_films(Cur(rows)))
    assert sorted(films) == ["Q123", "Q991"], sorted(films)
    assert films["Q123"] == rl.build_text(raw()) + "\n\n## Controversy\nIt caused protests.", films["Q123"]
    assert "plot" not in films["Q123"].lower()


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
        print(f"ok  {t.__name__}")
    print(f"{len(tests)} tests passed")
