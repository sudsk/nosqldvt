import datetime as dt
from decimal import Decimal

from bson import Decimal128, Int64, ObjectId

from nosqldvt.normalize import canonical, doc_hash, field_diffs, id_key, numbers_close, remove_fields


def test_field_order_does_not_matter():
    a = {"_id": 1, "a": 1, "b": {"x": 1, "y": 2}}
    b = {"b": {"y": 2, "x": 1}, "a": 1, "_id": 1}
    assert doc_hash(a) == doc_hash(b)


def test_array_order_matters():
    assert doc_hash({"a": [1, 2]}) != doc_hash({"a": [2, 1]})


def test_numeric_value_mode_treats_widths_as_equal():
    vals = [1, Int64(1), 1.0, Decimal128("1"), Decimal128("1.000")]
    hashes = {doc_hash({"n": v}) for v in vals}
    assert len(hashes) == 1


def test_numeric_strict_mode_distinguishes_types():
    assert doc_hash({"n": 1}, "strict") != doc_hash({"n": 1.0}, "strict")
    assert doc_hash({"n": 1}, "strict") != doc_hash({"n": Int64(1)}, "strict")


def test_bool_is_not_number():
    assert canonical(True) != canonical(1)


def test_decimal_fraction_normalisation():
    assert canonical(1.5) == canonical(Decimal128("1.50"))
    assert canonical(0.1) != canonical(0.2)


def test_datetime_timezone_normalised():
    naive = dt.datetime(2026, 1, 1, 12, 0, 0, 123000)
    aware = dt.datetime(2026, 1, 1, 13, 0, 0, 123000, tzinfo=dt.timezone(dt.timedelta(hours=1)))
    assert canonical(naive) == canonical(aware)


def test_string_vs_objectid_differs():
    oid = ObjectId()
    assert id_key(oid) != id_key(str(oid))


def test_remove_fields_nested_and_arrays():
    doc = {"a": 1, "b": {"c": 2, "d": 3}, "items": [{"p": 1, "q": 2}, {"p": 3, "q": 4}]}
    out = remove_fields(doc, ["b.c", "items.q"])
    assert out == {"a": 1, "b": {"d": 3}, "items": [{"p": 1}, {"p": 3}]}
    assert doc["b"]["c"] == 2  # original untouched


def test_field_diffs_reports_paths():
    src = {"a": 1, "b": {"c": 2}, "arr": [1, 2], "gone": 1}
    tgt = {"a": 1, "b": {"c": 3}, "arr": [1, 5], "new": 1}
    paths = [p for p, _, _ in field_diffs(src, tgt)]
    assert paths == ["arr.1", "b.c", "gone", "new"]


def test_numbers_close():
    assert numbers_close(1, 1.0, 1e-9)
    assert numbers_close(Decimal128("100.0000000001"), 100, 1e-9)
    assert not numbers_close(100, 101, 1e-9)
    assert numbers_close(Decimal("0"), 0, 0)
