"""Tests for removed Wikipedia pages (WIKIPEDIA-CRAWLER-029), without a database.

A page leaves Wikipedia when its article is deleted (parse API "missingtitle"), when Wikidata
unlinks it, or when it is absent from a whole monthly snapshot. In each case the page row is
kept with PAGE_EXISTS = 0 and its sections, links, references and images are deleted.

    uv run python test_wikipedia_page_removed.py
"""

import gzip
import os
import tempfile
from datetime import datetime, timezone

import wikipedia_page_writer as wpw


class Cur:
    """Records every statement; answers the SELECT of a live page row from ``live``."""

    def __init__(self, live=True):
        self.sql, self.live, self.rows = [], live, []

    def execute(self, s, params=None):
        self.sql.append((s, params))

    def fetchone(self):
        return {"ID_ROW": 1} if self.live else None

    def fetchall(self):
        return self.rows


class Conn:
    def commit(self):
        pass


def _patched(fn):
    def run():
        saved = wpw.cp.connectioncp
        wpw.cp.connectioncp = Conn()
        try:
            fn()
        finally:
            wpw.cp.connectioncp = saved
    run.__name__ = fn.__name__
    return run


@_patched
def test_markpageremoved_live_page():
    cur = Cur(live=True)
    assert wpw.f_markpageremoved("Q1", "fr", cur, "test") is True
    stmts = [s for s, _ in cur.sql]
    assert any(s.startswith("UPDATE T_WC_WIKIPEDIA_PAGE_LANG SET PAGE_EXISTS = 0") for s in stmts), stmts
    for table in wpw.PAGE_CONTENT_TABLES:
        assert f"DELETE FROM {table} WHERE ID_WIKIDATA = %s AND LANG = %s" in stmts, table
    assert all(p == ("Q1", "fr") for s, p in cur.sql if s.startswith("DELETE")), cur.sql


@_patched
def test_markpageremoved_already_removed_still_cleans_content():
    cur = Cur(live=False)
    assert wpw.f_markpageremoved("Q1", "en", cur, "test") is False
    stmts = [s for s, _ in cur.sql]
    assert not any(s.startswith("UPDATE") for s in stmts), stmts
    assert sum(s.startswith("DELETE") for s in stmts) == len(wpw.PAGE_CONTENT_TABLES)


def test_sitelinkremoved_only_on_positive_answer():
    f = wpw.f_sitelinkremoved
    assert f({"Q1": {"id": "Q1", "sitelinks": {"enwiki": {"title": "X"}}}}, "Q1", "frwiki") is True
    assert f({"Q1": {"id": "Q1", "sitelinks": {}}}, "Q1", "enwiki") is True
    assert f({"Q1": {"id": "Q1", "sitelinks": {"enwiki": {"title": "X"}}}}, "Q1", "enwiki") is False
    assert f({}, "Q1", "enwiki") is False                                   # not in the answer
    assert f(None, "Q1", "enwiki") is False                                 # API error
    assert f({"Q1": {"id": "Q1", "missing": ""}}, "Q1", "enwiki") is False  # item deleted
    assert f({"Q1": {"id": "Q2", "sitelinks": {}}}, "Q1", "enwiki") is False  # redirected item
    assert f({"Q1": {"id": "Q1"}}, "Q1", "enwiki") is False                 # sitelinks not asked


@_patched
def test_writelangtodb_missing_marks_removed():
    calls = []
    saved = wpw.cp.f_sqlupdatearray
    wpw.cp.f_sqlupdatearray = lambda *a, **k: calls.append(a)
    try:
        cur = Cur(live=True)
        payload = {"missing": True, "success": False, "site_key": "enwiki", "page_title": "Gone"}
        r = wpw.f_writelangtodb(payload, 1, "Q1", "en", "movie", 201, "", "", cur, 5, 7)
        assert r == (5, 7)
        assert not calls, "PAGE_EXISTS = 1 must not be written for a deleted article"
        assert any(s.startswith("UPDATE T_WC_WIKIPEDIA_PAGE_LANG SET PAGE_EXISTS = 0") for s, _ in cur.sql)
    finally:
        wpw.cp.f_sqlupdatearray = saved


def _sweep_env(tmp, chunks, live_rows, linked=(), unanswered=()):
    """Title maps in tmp, a fake connection answering live_rows; returns (ingest module, marked).

    Wikidata is faked: every Qid has lost its sitelinks, except those in ``linked`` (still
    linked to enwiki and frwiki) and those in ``unanswered`` (left out of the answer).
    """
    import wikipedia_dump_ingest as wdi
    marked, svs = [], {}

    def fake_batch(ids, props, langs):
        return {"entities": {q: {"id": q, "sitelinks": ({"enwiki": {}, "frwiki": {}} if q in linked else {})}
                             for q in ids if q not in unanswered}}
    wdi.get_linked_pages_batch = fake_batch
    cur = Cur()
    cur.rows = live_rows
    wdi.cp.f_getconnection = lambda: type("C", (), {"cursor": lambda self: cur})()
    wdi.cp.connectioncp = Conn()
    wdi.f_markpageremoved = lambda qid, lang, c, why, blncommit=True: marked.append(qid)
    wdi.sv_set = lambda name, value, desc: svs.__setitem__(name, value)
    for chunk, qids in chunks.items():
        with gzip.open(os.path.join(tmp, f"{chunk}.tsv.gz"), "wt", encoding="utf-8") as fh:
            for q in qids:
                fh.write(f"Title of {q}\t{q}\t0\n")
    return wdi, marked, svs


def test_sweep_marks_absent_pages_only():
    old = datetime(2026, 10, 1)
    after = datetime(2026, 11, 20)                  # read live after the snapshot: kept
    rows = [{"ID_WIKIDATA": f"Q{i}", "LAST_SUCCESS_AT": old, "WIKIPEDIA_PAGE_TITLE": f"Page {i}"} for i in range(1, 101)]
    rows.append({"ID_WIKIDATA": "Q999", "LAST_SUCCESS_AT": after, "WIKIPEDIA_PAGE_TITLE": "New page"})
    with tempfile.TemporaryDirectory() as tmp:
        seen = [f"Q{i}" for i in range(1, 101) if i != 7]
        wdi, marked, svs = _sweep_env(tmp, {"c0": seen[:50], "c1": seen[50:]}, rows)
        date = "2026-11-01T00:00:00Z"
        assert wdi.sweep_removed("en", date, ["c0", "c1"], tmp, write=False) == 1
        assert marked == []                        # dry run
        assert wdi.sweep_removed("en", date, ["c0", "c1"], tmp, write=True) == 1
        assert marked == ["Q7"], marked
        assert svs.get("ensweepdone") == date


def test_sweep_keeps_other_namespaces_and_redirect_sitelinks():
    # First dry run on the VPS: categories and sitelinks to redirects made up nearly all of the
    # 91,000 "absent" pages. Neither may be marked removed.
    old = datetime(2026, 10, 1)
    rows = [{"ID_WIKIDATA": f"Q{i}", "LAST_SUCCESS_AT": old, "WIKIPEDIA_PAGE_TITLE": f"Page {i}"} for i in range(1, 201)]
    rows += [
        {"ID_WIKIDATA": "Q1001", "LAST_SUCCESS_AT": old, "WIKIPEDIA_PAGE_TITLE": "Catégorie:Film tourné aux Açores"},
        {"ID_WIKIDATA": "Q1002", "LAST_SUCCESS_AT": old, "WIKIPEDIA_PAGE_TITLE": "Peter_Pettigrow"},   # redirect sitelink
        {"ID_WIKIDATA": "Q1003", "LAST_SUCCESS_AT": old, "WIKIPEDIA_PAGE_TITLE": "Star Trek: Gone"},    # colon, article
    ]
    with tempfile.TemporaryDirectory() as tmp:
        wdi, marked, svs = _sweep_env(tmp, {"c0": [f"Q{i}" for i in range(1, 201)]}, rows)
        with gzip.open(os.path.join(tmp, "c0.tsv.gz"), "at", encoding="utf-8") as fh:
            fh.write("Peter Pettigrow\tQ5555\t1\n")       # filed under the target article's Qid
        assert wdi.sweep_removed("fr", "2026-11-01T00:00:00Z", ["c0"], tmp, write=True) == 1
        assert marked == ["Q1003"], marked


def test_sweep_refuses_missing_map_and_mass_removal():
    rows = [{"ID_WIKIDATA": f"Q{i}", "LAST_SUCCESS_AT": None, "WIKIPEDIA_PAGE_TITLE": f"Page {i}"} for i in range(1, 101)]
    with tempfile.TemporaryDirectory() as tmp:
        wdi, marked, svs = _sweep_env(tmp, {"c0": [f"Q{i}" for i in range(1, 51)]}, rows)
        date = "2026-11-01T00:00:00Z"
        assert wdi.sweep_removed("fr", date, ["c0", "c1"], tmp, write=True) is None   # c1 has no map
        assert wdi.sweep_removed("fr", date, ["c0"], tmp, write=True) is None         # 50 % absent
        assert marked == [] and not svs
        assert wdi.sweep_removed("fr", date, ["c0"], tmp, write=True, force=True) == 50
        # A map older than the snapshot is one of the previous month's: refused.
        os.utime(os.path.join(tmp, "c0.tsv.gz"), (0, datetime(2026, 10, 2, tzinfo=timezone.utc).timestamp()))
        assert wdi.sweep_removed("fr", date, ["c0"], tmp, write=True, force=True) is None


def test_sweep_marks_only_what_wikidata_confirms():
    # Second dry run on the VPS: live articles (Pittenweem, Norambuena, ...) missing from the
    # snapshot. Absent but still linked on Wikidata, or unanswered: kept.
    old = datetime(2026, 10, 1)
    rows = [{"ID_WIKIDATA": f"Q{i}", "LAST_SUCCESS_AT": old, "WIKIPEDIA_PAGE_TITLE": f"Page {i}"} for i in range(1, 204)]
    with tempfile.TemporaryDirectory() as tmp:
        wdi, marked, svs = _sweep_env(tmp, {"c0": [f"Q{i}" for i in range(1, 201)]}, rows,
                                      linked={"Q201"}, unanswered={"Q202"})
        assert wdi.sweep_removed("en", "2026-11-01T00:00:00Z", ["c0"], tmp, write=True) == 1
        assert marked == ["Q203"], marked

        def broken(ids, props, langs):
            raise RuntimeError("maxlag")
        wdi.get_linked_pages_batch = broken
        marked.clear()
        assert wdi.sweep_removed("en", "2026-11-01T00:00:00Z", ["c0"], tmp, write=True) == 0
        assert marked == []


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
        print(f"ok  {t.__name__}")
    print(f"{len(tests)} tests passed")
