import datetime as dt

import pytest

from dbt_bouncer import json_utils
from dbt_bouncer.enums import CheckOutcome


def test_loads_decodes_bytes_and_str():
    """Both bytes and str documents decode to plain Python values."""
    assert json_utils.loads(b'{"a": [1, 2.5, null, true]}') == {
        "a": [1, 2.5, None, True]
    }
    assert json_utils.loads('"x"') == "x"


def test_loads_keeps_ints_beyond_64_bits():
    """Ints beyond 64 bits decode exactly, not as floats."""
    assert json_utils.loads(b"123456789012345678901234567890") == (
        123456789012345678901234567890
    )


@pytest.mark.parametrize(
    "document",
    [
        pytest.param(b'{"a":', id="truncated"),
        pytest.param(b"NaN", id="nan"),
        pytest.param(b"Infinity", id="infinity"),
    ],
)
def test_loads_rejects_invalid_json(document):
    """Truncated documents and non-standard literals raise ValueError."""
    with pytest.raises(ValueError, match="Invalid JSON"):
        json_utils.loads(document)


def test_loads_does_not_mix_keys_across_calls():
    """A key from one call never leaks into the result of a later call."""
    assert json_utils.loads(b'{"admin": false}') == {"admin": False}
    assert json_utils.loads(b'{"group:x": true}') == {"group:x": True}


def test_dumps_compact_and_indented():
    """Output is compact by default and indented when asked."""
    value = {"a": [1, {"b": "é"}]}

    assert json_utils.dumps(value) == '{"a":[1,{"b":"é"}]}'.encode()
    assert json_utils.dumps(value, indent=2) == (
        '{\n  "a": [\n    1,\n    {\n      "b": "é"\n    }\n  ]\n}'.encode()
    )


def test_dumps_encodes_enums_dates_and_nan():
    """Enums encode as values, dates as ISO 8601, and NaN as null."""
    value = {
        "date": dt.date(2026, 12, 11),
        "nan": float("nan"),
        "outcome": CheckOutcome.SUCCESS,
    }

    assert json_utils.loads(json_utils.dumps(value)) == {
        "date": "2026-12-11",
        "nan": None,
        "outcome": "success",
    }


def test_dumps_rejects_value_with_no_json_form():
    """An arbitrary object raises ValueError."""
    with pytest.raises(ValueError, match="Cannot encode value as JSON"):
        json_utils.dumps({"a": object()})


def test_dumps_sorted_sorts_keys_at_every_level():
    """Equal mappings in a different order give identical bytes."""
    first = {"b": 1, "a": {"d": [{"z": 1, "y": 2}], "c": None}}
    second = {"a": {"c": None, "d": [{"y": 2, "z": 1}]}, "b": 1}

    assert json_utils.dumps_sorted(first) == json_utils.dumps_sorted(second)
    assert json_utils.dumps_sorted(first) == (
        b'{"a":{"c":null,"d":[{"y":2,"z":1}]},"b":1}'
    )


def test_dumps_sorted_converts_scalar_keys_and_dates():
    """Scalar keys convert as JSON writes them, and dates become ISO strings."""
    value = {
        1: "int",
        2.5: "float",
        "a": "str",
        None: "none",
        False: "bool",
        "when": (dt.datetime(2026, 12, 11, 9, 30), dt.time(1, 2)),
    }

    assert json_utils.dumps_sorted(value) == (
        b'{"1":"int","2.5":"float","a":"str","false":"bool","null":"none",'
        b'"when":["2026-12-11T09:30:00","01:02:00"]}'
    )


@pytest.mark.parametrize(
    "value",
    [
        pytest.param({"a": b"binary"}, id="bytes"),
        pytest.param({"a": float("nan")}, id="nan"),
        pytest.param({("a", "b"): 1}, id="tuple_key"),
    ],
)
def test_dumps_sorted_rejects_value_with_no_json_form(value):
    """Bytes, NaN and non-scalar keys raise TypeError."""
    with pytest.raises(TypeError, match="Cannot encode value as JSON"):
        json_utils.dumps_sorted(value)
