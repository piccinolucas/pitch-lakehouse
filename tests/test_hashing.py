from datetime import date, datetime

from pitch_lakehouse.core.hashing import HASH_COLUMN, reference_row_hash

COLUMNS = {
    "id": "string",
    "n": "int64",
    "xg": "float64",
    "flag": "bool",
    "at": "timestamp",
    "day": "date",
}
ROWS = [
    {
        "id": "a",
        "n": 1,
        "xg": 0.0761,
        "flag": True,
        "at": datetime(2022, 12, 18, 15, 0),
        "day": date(2022, 12, 18),
    },
    {
        "id": "b",
        "n": -7,
        "xg": 1e-05,
        "flag": False,
        "at": datetime(1999, 1, 1, 0, 0, 0, 123456),
        "day": date(1999, 1, 1),
    },
    {"id": "c", "n": None, "xg": None, "flag": None, "at": None, "day": None},
    {
        "id": "Ángel Di María",
        "n": 2**40,
        "xg": 1.0,
        "flag": True,
        "at": datetime(2030, 6, 1),
        "day": date(2030, 6, 1),
    },
]


def test_engine_hash_matches_reference(engine):
    frame = engine.with_row_hash(engine.from_records(ROWS, COLUMNS), COLUMNS)
    got = {r["id"]: r[HASH_COLUMN] for r in engine.to_records(frame)}
    assert got == {r["id"]: reference_row_hash(r, COLUMNS) for r in ROWS}


def test_hash_changes_when_any_business_value_changes():
    base = ROWS[0]
    for column in COLUMNS:
        if column == "id":
            continue
        changed = {**base, column: None}
        assert reference_row_hash(changed, COLUMNS) != reference_row_hash(base, COLUMNS), column
