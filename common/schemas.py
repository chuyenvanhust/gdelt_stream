"""GDELT 2.0 schemas (tab-separated, no header). Events=61 cols, Mentions=16 cols."""
_ACTOR = [("Code", "string"), ("Name", "string"), ("CountryCode", "string"), ("KnownGroupCode", "string"),
          ("EthnicCode", "string"), ("Religion1Code", "string"), ("Religion2Code", "string"),
          ("Type1Code", "string"), ("Type2Code", "string"), ("Type3Code", "string")]
_GEO = [("Type", "int"), ("FullName", "string"), ("CountryCode", "string"), ("ADM1Code", "string"),
        ("ADM2Code", "string"), ("Lat", "double"), ("Long", "double"), ("FeatureID", "string")]

EVENT_COLUMNS = (
    [("GLOBALEVENTID", "long"), ("SQLDATE", "int"), ("MonthYear", "int"), ("Year", "int"), ("FractionDate", "double")]
    + [(f"Actor1{n}", t) for n, t in _ACTOR]
    + [(f"Actor2{n}", t) for n, t in _ACTOR]
    + [("IsRootEvent", "int"), ("EventCode", "string"), ("EventBaseCode", "string"), ("EventRootCode", "string"),
       ("QuadClass", "int"), ("GoldsteinScale", "double"), ("NumMentions", "int"), ("NumSources", "int"),
       ("NumArticles", "int"), ("AvgTone", "double")]
    + [(f"Actor1Geo_{n}", t) for n, t in _GEO]
    + [(f"Actor2Geo_{n}", t) for n, t in _GEO]
    + [(f"ActionGeo_{n}", t) for n, t in _GEO]
    + [("DATEADDED", "string"), ("SOURCEURL", "string")]
)
assert len(EVENT_COLUMNS) == 61, len(EVENT_COLUMNS)

MENTION_COLUMNS = [  # TODO(impl): optional stretch (mentions stream); only schema provided
    ("GLOBALEVENTID", "long"), ("EventTimeDate", "string"), ("MentionTimeDate", "string"), ("MentionType", "int"),
    ("MentionSourceName", "string"), ("MentionIdentifier", "string"), ("SentenceID", "int"),
    ("Actor1CharOffset", "int"), ("Actor2CharOffset", "int"), ("ActionCharOffset", "int"), ("InRawText", "int"),
    ("Confidence", "int"), ("MentionDocLen", "int"), ("MentionDocTone", "double"),
    ("MentionDocTranslationInfo", "string"), ("Extras", "string"),
]
assert len(MENTION_COLUMNS) == 16

# Reserved id range for synthetic/canary events (never collides with real GDELT ids)
SYNTHETIC_ID_BASE = 9_000_000_000_000
