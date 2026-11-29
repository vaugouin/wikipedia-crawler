"""Country codes of a banned or censored reception label, read from its free-text DETAIL.

Claude Haiku writes, for the labels banned (14) and censored (15) of
T_WC_T2S_MOVIE_RECEPTION_LABEL, the places of the ban or of the cuts as free text in DETAIL
("United Kingdom", "UK", "Chicago, Kansas", "Memphis, Tennessee; Atlanta, Georgia; India").
Text-to-SQL cannot filter that text without a LIKE, and a LIKE on "UK" also matches "Ukraine"
and never matches the French "Royaume-Uni". This module turns DETAIL into rows of
T_WC_T2S_MOVIE_RECEPTION_LABEL_COUNTRY: one upper-case ISO 3166-1 alpha-2 code per country,
the code the API already writes for production countries, with a scope:

- national: the text names the country itself;
- local: the text names a place inside it (a city, a state, a province, a council). A ban in
  Chicago counts as a ban in the United States, scope local, as Philippe decided on
  2026-11-29, so that "banned in the United States" keeps those films and the answer can say
  where from DETAIL.

A country that no longer exists and split keeps the code TMDb gives it in its production
countries, which T_WC_COUNTRY also holds (SU Soviet Union, YU Yugoslavia, XC Czechoslovakia,
XG East Germany; CS is Serbia and Montenegro there, never Czechoslovakia). A country absorbed
into one current country takes today's code: West Germany, the German Reich and Nazi Germany
are DE, Burma is MM, Siam is TH.
Vague areas ("Arab world", "many countries", "Eastern Bloc") give no row: they name no country.
The Gulf Cooperation Council is the one group named often enough, with a fixed membership, to
be expanded.

The labels controversial (13) and the others never go through here: their DETAIL is a theme or
a scope, not a place (inventory of 2026-11-29, doc/sql/check-reception-label-detail-*.sql).

A part found in none of the tables below (a new city, a new spelling) is resolved by an LLM,
the model of the API's entity extraction task (gpt-6-sol, OpenAI, OPENAI_API_KEY): the whole
DETAIL is sent, for context, and the answer gives codes and scopes under the same rules. No
key, or no answer, leaves the unknown part without a country and says so in the log.

Usage: `uv run python reception_countries.py <details.txt>` prints the unknown parts of the
DETAIL values listed one per line, without calling the LLM.
"""

import json
import os
import re
import sys

# Same model as the API's entity extraction (fastapi-text2sql entity.py,
# strentityextractionmodeldefault). GPT-6 refuses an explicit temperature and has no "none"
# effort: "low" is its cheapest rung, enough for a closed lookup.
STRCOUNTRYLLMMODEL = "gpt-6-sol"
# Two-letter answers that are not countries (ISO 3166-1 reserved or user-assigned codes),
# except the codes of split countries kept above.
SETNONCOUNTRYCODES = {"EU", "EZ", "UN", "XK", "ZZ", "AA", "QM", "QO", "QP", "QS"}
_llm_cache = {}

LABELS_WITH_COUNTRIES = (14, 15)

NATIONAL = {
    "afghanistan": "AF", "algeria": "DZ", "argentina": "AR", "australia": "AU", "austria": "AT",
    "bahrain": "BH", "bangladesh": "BD", "belarus": "BY", "republic of belarus": "BY",
    "belgium": "BE", "bhutan": "BT", "brazil": "BR", "britain": "GB", "brunei": "BN",
    "bulgaria": "BG", "burma": "MM", "myanmar": "MM", "cambodia": "KH", "canada": "CA",
    "chile": "CL", "china": "CN", "mainland china": "CN", "people's republic of china": "CN",
    "colombia": "CO", "costa rica": "CR", "cuba": "CU", "cyprus": "CY",
    "czechoslovakia": "XC", "czechoslovak socialist republic": "XC", "denmark": "DK",
    "east germany": "XG", "ecuador": "EC", "egypt": "EG", "england": "GB", "finland": "FI",
    "france": "FR", "francoist spain": "ES", "germany": "DE", "west germany": "DE",
    "federal republic of germany": "DE", "german reich": "DE", "nazi germany": "DE",
    "greece": "GR", "hong kong": "HK", "hungary": "HU", "iceland": "IS", "india": "IN",
    "indonesia": "ID", "iran": "IR", "iraq": "IQ", "ireland": "IE", "republic of ireland": "IE",
    "irish free state": "IE", "israel": "IL", "italy": "IT", "japan": "JP", "jordan": "JO",
    "kazakhstan": "KZ", "kenya": "KE", "korea": "KR", "south korea": "KR", "north korea": "KP",
    "kuwait": "KW", "kyrgyzstan": "KG", "lebanon": "LB", "malaysia": "MY", "maldives": "MV",
    "malta": "MT", "mexico": "MX", "morocco": "MA", "nepal": "NP", "netherlands": "NL",
    "new caledonia": "NC", "new zealand": "NZ", "nigeria": "NG", "norway": "NO", "oman": "OM",
    "pakistan": "PK", "palestine": "PS", "panama": "PA", "papua new guinea": "PG", "peru": "PE",
    "philippines": "PH", "poland": "PL", "portugal": "PT", "qatar": "QA", "romania": "RO",
    "russia": "RU", "russian federation": "RU", "samoa": "WS", "saudi arabia": "SA",
    "senegal": "SN", "siam": "TH", "singapore": "SG", "south africa": "ZA",
    "soviet union": "SU", "soviet union outside armenia": "SU", "spain": "ES",
    "sri lanka": "LK", "sweden": "SE", "switzerland": "CH", "syria": "SY", "taiwan": "TW",
    "tanzania": "TZ", "thailand": "TH", "trinidad": "TT", "trinidad and tobago": "TT",
    "tunisia": "TN", "turkey": "TR", "uganda": "UG", "ukraine": "UA",
    "united arab emirates": "AE", "uae": "AE", "u.a.e.": "AE", "united kingdom": "GB", "uk": "GB",
    "united states": "US", "united states of america": "US", "u.s.": "US", "us": "US",
    "usa": "US", "uzbekistan": "UZ", "venezuela": "VE", "vietnam": "VN", "viet nam": "VN",
    "yugoslavia": "YU", "zimbabwe": "ZW",
}

# Every name this module knows for a country: NATIONAL above, then, once load_country_names()
# has run, the English and French names and the | aliases of T_WC_COUNTRY, the reference that
# tmdb-person-preprocess reads for places of birth (262 countries, 4,742 names on 2026-11-29).
# NATIONAL wins on a conflict, because two of its choices differ from that table on purpose:
# T_WC_COUNTRY files "east germany" under DE (a place of birth takes today's country) and
# "burma" under the defunct BU, while a ban keeps East Germany apart (XG) and files Burma under
# today's MM. Seven names of NATIONAL are not in the table (britain, mainland china, u.a.e.,
# siam, nazi germany, francoist spain, soviet union outside armenia), checked with
# doc/sql/check-country-names-for-reception.sql.
COUNTRY_NAMES = dict(NATIONAL)


def load_country_names(cursor):
    """Add the names and aliases of T_WC_COUNTRY to COUNTRY_NAMES, NATIONAL keeping priority.

    Current countries first, then the defunct ones (DELETED = 1), so a name shared by both
    goes to the current country, as in tmdb-person-preprocess.
    """
    cursor.execute("SELECT COUNTRY_CODE, COUNTRY_NAME_EN, COUNTRY_NAME_FR, COUNTRY_ALIASES "
                   "FROM T_WC_COUNTRY ORDER BY COALESCE(DELETED, 0), COUNTRY_CODE")
    added = 0
    for row in cursor.fetchall():
        if not isinstance(row, dict):
            row = dict(zip(("COUNTRY_CODE", "COUNTRY_NAME_EN", "COUNTRY_NAME_FR", "COUNTRY_ALIASES"), row))
        code = (row["COUNTRY_CODE"] or "").strip().upper()
        if not re.fullmatch(r"[A-Z]{2}", code) or code in SETNONCOUNTRYCODES:
            continue
        names = [row["COUNTRY_NAME_EN"], row["COUNTRY_NAME_FR"]] + (row["COUNTRY_ALIASES"] or "").split("|")
        for name in names:
            key = _key(name or "")
            if key and key not in COUNTRY_NAMES:
                COUNTRY_NAMES[key] = code
                added += 1
    return added


LOCAL = {
    # United States
    "atlanta": "US", "boston": "US", "providence": "US", "california": "US", "chicago": "US",
    "kansas": "US", "new york": "US", "new york city": "US", "new york state": "US",
    "pennsylvania": "US", "ohio": "US", "lorain": "US", "omaha": "US", "new orleans": "US",
    "dallas": "US", "texas": "US", "denver": "US", "maryland": "US", "massachusetts": "US",
    "memphis": "US", "tennessee": "US", "michigan": "US", "milwaukee": "US", "wisconsin": "US",
    "oklahoma": "US", "oklahoma county": "US", "pittsburgh": "US", "st. louis": "US",
    "minneapolis": "US", "virginia": "US", "worcester": "US", "georgia": "US",
    "within a 30-mile radius of portland": "US", "several american states": "US",
    "southern and new england us states": "US", "some us cities and states": "US",
    "several us cities and states": "US", "other american states": "US",
    "parts of the united states": "US", "some parts of the united states": "US",
    "several other major cities in the united states": "US",
    "state film censorship boards in the united states": "US",
    "united states military establishments": "US",
    # Canada
    "alberta": "CA", "british columbia": "CA", "manitoba": "CA", "winnipeg": "CA",
    "nova scotia": "CA", "ontario": "CA", "quebec": "CA", "québec": "CA", "saskatchewan": "CA",
    # United Kingdom
    "birmingham": "GB", "cardiff": "GB", "kirklees": "GB", "north lanarkshire": "GB",
    "walsall": "GB", "westminster": "GB", "london": "GB", "tameside": "GB",
    "dinefwr borough": "GB", "ceredigion": "GB", "northern ireland": "GB",
    "some areas of britain": "GB",
    # India
    "assam": "IN", "bengal": "IN", "west bengal": "IN", "bombay": "IN", "bihar": "IN",
    "gujarat": "IN", "karnataka": "IN", "kerala": "IN", "madhya pradesh": "IN",
    "chhattisgarh": "IN", "jharkhand": "IN", "mansa": "IN", "maharashtra": "IN",
    "chandigarh": "IN", "haryana": "IN", "delhi": "IN", "j&k": "IN", "sikkim": "IN",
    "tamil nadu": "IN", "uttar pradesh": "IN", "andhra pradesh": "IN",
    # Others
    "buenos aires": "AR", "kelly country": "AU", "new south wales": "AU", "queensland": "AU",
    "victoria": "AU", "vienna": "AT", "shanghai": "CN", "cundinamarca department": "CO",
    "bavaria": "DE", "munich": "DE", "stuttgart": "DE", "west berlin": "DE",
    "british occupation zone": "DE", "british occupation zones in germany": "DE",
    "les herbiers": "FR", "paris": "FR", "dubrovnik": "HR", "budapest": "HU",
    "east kalimantan": "ID", "makassar": "ID", "padang": "ID", "palembang": "ID",
    "pekanbaru": "ID", "depok": "ID", "garut": "ID", "pontianak": "ID", "kubu raya": "ID",
    "some regions of indonesia": "ID", "jerusalem": "IL", "qom": "IR", "kuala lumpur": "MY",
    "mexico city": "MX", "kathmandu": "NP", "pokhara": "NP", "muscat": "OM",
    "punjab province": "PK", "sindh": "PK", "some towns in poland": "PL",
    "russia's north caucasus": "RU", "saint petersburg": "RU", "zanzibar": "TZ",
}

# Groups with a fixed membership, and the parts named only to say "and elsewhere".
GCC = ("BH", "KW", "OM", "QA", "SA", "AE")
GROUPS = {
    "gcc countries": GCC, "gulf cooperation council countries": GCC,
    "all gulf cooperation council countries": GCC,
    "gcc": tuple(c for c in GCC if c != "OM"),  # only ever written "GCC (excluding Oman)"
    "gcc countries except uae": tuple(c for c in GCC if c != "AE"),
}
VAGUE = {
    "27 countries", "15 other countries", "22 other arab countries", "abroad", "allied powers",
    "almost all arab countries except lebanon", "arab world", "communist countries",
    "eastern bloc", "foreign markets", "many countries", "many european countries",
    "many muslim and some arab nations", "many parts of europe", "middle east",
    "most markets", "most of francophone africa", "nazi-occupied europe", "north america",
    "occupied countries of europe", "outside france", "several arab countries in the persian gulf region",
    "several asian countries", "several cities", "several commonwealth of independent states member-countries",
    "several countries", "several latin american countries", "several other countries",
    "several states", "some regions", "southeast asia", "totalitarian states", "worldwide",
}

_LOCAL_HINT = re.compile(r"\b(local|city|cities|state boards|councils?)\b", re.I)
_PREFIX = re.compile(r"^(including|and)\s+(the\s+)?", re.I)


def _split(detail):
    """Split on commas and semicolons that are not inside parentheses."""
    parts, depth, cur = [], 0, ""
    for ch in detail:
        depth += ch == "("
        depth -= ch == ")"
        if ch in ",;" and depth == 0:
            parts.append(cur)
            cur = ""
        else:
            cur += ch
    parts.append(cur)
    return [p.strip() for p in parts if p.strip()]


def _key(text):
    return " ".join(_PREFIX.sub("", text.strip()).lower().split())


def _part(part):
    """Return ([(code, scope)], unknown_text_or_None) for one part of DETAIL."""
    paren = re.search(r"\(([^)]*)\)", part)
    bare = _key(re.sub(r"\([^)]*\)", " ", part))
    inner = _key(paren.group(1)) if paren else ""
    for key in (bare, inner) if inner else (bare,):
        if key in COUNTRY_NAMES:
            # "United Kingdom (local councils)", "United States (Chicago)": a place inside
            local = key == bare and paren and (_LOCAL_HINT.search(paren.group(1))
                                               or LOCAL.get(inner) == COUNTRY_NAMES[key])
            return [(COUNTRY_NAMES[key], "local" if local else "national")], None
        if key in LOCAL:
            return [(LOCAL[key], "local")], None
        if key in GROUPS:
            return [(c, "national") for c in GROUPS[key]], None
        if key in VAGUE:
            return [], None
    return [], part


_LLM_PROMPT = """You map the places where a film was banned or censored to countries.
Input: a short English text from Wikipedia naming those places.
Return every country the text names or that contains a place the text names, as an upper-case
ISO 3166-1 alpha-2 code, with scope "national" when the text names the country itself and
"local" when it names a place inside it (a city, a state, a province, a council).
Rules: a country that no longer exists and split takes these codes: Soviet Union SU,
Yugoslavia YU, Czechoslovakia XC, East Germany XG. A country absorbed into one current country
takes today's code (West Germany DE, Burma MM). A group of countries with no named member
("Arab world", "many countries", "Europe") gives nothing. When unsure, give nothing.
Text: """


def _llm_countries(detail):
    """Ask the entity extraction model for {code: scope}; {} when no key or no answer."""
    if detail in _llm_cache:
        return _llm_cache[detail]
    result = {}
    key = os.getenv("OPENAI_API_KEY")
    if key:
        try:
            import openai
            client = openai.OpenAI(api_key=key)
            schema = {"type": "object", "additionalProperties": False, "required": ["countries"],
                      "properties": {"countries": {"type": "array", "items": {
                          "type": "object", "additionalProperties": False,
                          "required": ["code", "scope"],
                          "properties": {"code": {"type": "string"},
                                         "scope": {"type": "string", "enum": ["national", "local"]}}}}}}
            resp = client.chat.completions.create(
                model=STRCOUNTRYLLMMODEL, reasoning_effort="low",
                messages=[{"role": "user", "content": _LLM_PROMPT + detail}],
                response_format={"type": "json_schema", "json_schema": {
                    "name": "countries", "schema": schema, "strict": True}})
            for row in json.loads(resp.choices[0].message.content)["countries"]:
                code = str(row["code"]).strip().upper()
                if re.fullmatch(r"[A-Z]{2}", code) and code not in SETNONCOUNTRYCODES:
                    if result.get(code) != "local":
                        result[code] = row["scope"]
        except Exception as exc:  # a failed lookup must not stop the crawl
            print(f"reception_countries: LLM lookup failed for {detail!r}: {exc}")
    _llm_cache[detail] = result
    return result


def detail_to_countries(detail, use_llm=True):
    """Return ({code: scope}, [unknown parts]) for one DETAIL value.

    Unknown parts go to the LLM (whole DETAIL as context) when use_llm is true; the parts
    still unknown afterwards are those the LLM could not place, reported for the log.

    A country named next to a place inside it ("Chicago, United States", "Ontario, Canada")
    is the context of that place, not a second, national ban: local wins for that code.
    "Georgia" is the US state and "Worcester" the Massachusetts city: the quoted sentences of
    2026-11-29 (They Won't Forget, Klondike Annie, A Woman of Paris, all Hollywood films of
    the 1920s and 1930s) say so, and the country Georgia was then part of the Soviet Union.
    "Punjab" is the Pakistani province when Pakistan is named, the Indian state otherwise.
    """
    if not detail:
        return {}, []
    parts = _split(detail)
    found, unknown, pending = [], [], []
    for part in parts:
        k = _key(part)
        if k == "punjab":
            pending.append(k)
        else:
            rows, miss = _part(part)
            found += rows
            if miss:
                unknown.append(miss)
    codes = {c for c, _ in found}
    for k in pending:
        found.append(("PK", "local") if "PK" in codes else ("IN", "local"))
    if unknown and use_llm:
        llm = _llm_countries(detail)
        if llm:
            found += list(llm.items())
            unknown = []
    result = {}
    for code, scope in found:
        if result.get(code) != "local":
            result[code] = scope
    return result, unknown


if __name__ == "__main__":
    seen = set()
    for line in open(sys.argv[1], encoding="utf-8"):
        value = line.rstrip("\n").split("\t")[0]
        if not value or value == "NULL":
            continue
        _, unknown = detail_to_countries(value, use_llm=False)
        for u in unknown:
            if u not in seen:
                seen.add(u)
                print(f"unknown: {u!r} in {value!r}")
    print(f"{len(seen)} unknown parts")
