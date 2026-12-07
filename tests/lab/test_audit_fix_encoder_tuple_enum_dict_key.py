"""R3 4-Pillar Audit Defect #2 [P2] RED -> GREEN regression lock:
`jsonable_encoder` must not crash with `TypeError: unhashable type: 'list'`
when a dict key is an `Enum` whose `.value` is a hashable `tuple` or
`frozenset` (matching upstream `05e6df7` where `{TupleEnum.A: 1}` returns
`{(1, 2): 1}` and `{FrozensetEnum.D: 1}` returns `{frozenset({1, 2}): 1}`).

Meanwhile:
- Non-primitive elements inside the tuple/frozenset (e.g. `datetime.date`)
  are still recursively encoded while keeping the container hashable.
- Direct `custom_encoder` matching the `Enum` type itself still takes
  precedence (including raising `TypeError` if it returns an unhashable list).
- Plain non-Enum tuple keys `{(1, 2): 1}` still raise `TypeError` (upstream
  parity).
"""

import datetime
from collections.abc import Callable
from enum import Enum
from typing import Any, NamedTuple

import pytest
from fastapi.encoders import jsonable_encoder


class _TupleEnum(Enum):
    A = (1, 2)


class _NestedTupleEnum(Enum):
    B = ("ok", (1, 2))


class _DateTupleEnum(Enum):
    C = (datetime.date(2026, 6, 15), 1)


class _FrozensetEnum(Enum):
    D = frozenset({1, 2})


class _NestedFrozensetTupleEnum(Enum):
    E = (frozenset({1, 2}), ("x", datetime.date(2026, 6, 15)))


class _Coord(NamedTuple):
    x: int
    y: int


class _NamedTupleEnum(Enum):
    ORIGIN = _Coord(0, 0)
    NESTED = ("p", _Coord(3, 4))


class _WrapperEnum(Enum):
    W = _TupleEnum.A


class _TupleSubclassEnum(tuple[int, int], Enum):
    A = (1, 2)


class _UnhashableValueTupleEnum(Enum):
    BAD = ([1, 2],)


def test_audit_fix_encoder_tuple_and_frozenset_enum_dict_keys_all_paths() -> None:
    # Path 1: custom_encoder=None, unfiltered (include=None, exclude=None, exclude_none=False)
    assert jsonable_encoder({_TupleEnum.A: 1}) == {(1, 2): 1}
    assert jsonable_encoder({_NestedTupleEnum.B: 1}) == {("ok", (1, 2)): 1}
    assert jsonable_encoder({_DateTupleEnum.C: 1}) == {("2026-06-15", 1): 1}
    assert jsonable_encoder({_FrozensetEnum.D: 1}) == {frozenset({1, 2}): 1}
    assert jsonable_encoder({_NestedFrozensetTupleEnum.E: 1}) == {
        (frozenset({1, 2}), ("x", "2026-06-15")): 1
    }
    assert jsonable_encoder({_NamedTupleEnum.ORIGIN: 1}) == {(0, 0): 1}
    assert jsonable_encoder({_WrapperEnum.W: 1}) == {(1, 2): 1}

    # Path 2: custom_encoder=None, filtered / exclude_none=True
    assert jsonable_encoder(
        {_TupleEnum.A: 1, _FrozensetEnum.D: None}, exclude_none=True
    ) == {(1, 2): 1}
    include_keys: Any = {_NestedTupleEnum.B}
    assert jsonable_encoder(
        {_TupleEnum.A: 1, _NestedTupleEnum.B: 2},
        include=include_keys,
    ) == {("ok", (1, 2)): 2}
    exclude_keys: Any = {_DateTupleEnum.C}
    assert jsonable_encoder(
        {_DateTupleEnum.C: 1, _FrozensetEnum.D: 2},
        exclude=exclude_keys,
    ) == {frozenset({1, 2}): 2}

    # Path 3: custom_encoder provided (primitive encoder must NOT hijack Enum primitives)
    custom_str: dict[Any, Callable[[Any], Any]] = {str: lambda s: s.upper()}
    assert jsonable_encoder({_NestedTupleEnum.B: "v"}, custom_encoder=custom_str) == {
        ("ok", (1, 2)): "V"
    }
    assert jsonable_encoder({_FrozensetEnum.D: "v"}, custom_encoder=custom_str) == {
        frozenset({1, 2}): "V"
    }

    # Custom encoder matching non-primitive inner element (datetime.date) still applies
    custom_date: dict[Any, Callable[[Any], Any]] = {
        datetime.date: lambda d: f"D:{d.year}"
    }
    assert jsonable_encoder({_DateTupleEnum.C: 1}, custom_encoder=custom_date) == {
        ("D:2026", 1): 1
    }

    # Custom encoder matching NamedTuple, nested NamedTuple, tuple, or frozenset
    # inside Enum.value must honor custom_encoder consistently with _jsonable_encoder
    custom_coord: dict[Any, Callable[[Any], Any]] = {
        _Coord: lambda c: f"{c.x},{c.y}",
    }
    assert jsonable_encoder(
        {_NamedTupleEnum.ORIGIN: 1}, custom_encoder=custom_coord
    ) == {"0,0": 1}
    assert jsonable_encoder(
        {_NamedTupleEnum.NESTED: 2}, custom_encoder=custom_coord
    ) == {("p", "3,4"): 2}
    assert jsonable_encoder(
        {_TupleEnum.A: 1},
        custom_encoder={tuple: lambda t: f"{t[0]}-{t[1]}"},
    ) == {"1-2": 1}
    assert jsonable_encoder(
        {_FrozensetEnum.D: 1},
        custom_encoder={frozenset: lambda s: ",".join(map(str, sorted(s)))},
    ) == {"1,2": 1}


def test_audit_fix_encoder_tuple_enum_custom_encoder_precedence_and_non_enum_parity() -> (
    None
):
    # Direct custom_encoder on the Enum class takes precedence
    assert jsonable_encoder(
        {_TupleEnum.A: 1},
        custom_encoder={_TupleEnum: lambda e: "custom-key"},
    ) == {"custom-key": 1}

    # Tuple-subclass Enum matches custom_encoder={tuple: ...} (upstream precedence)
    assert jsonable_encoder(
        {_TupleSubclassEnum.A: 1},
        custom_encoder={tuple: lambda t: "tuple-override"},
    ) == {"tuple-override": 1}

    # Direct custom_encoder returning an unhashable list must still raise TypeError
    with pytest.raises(TypeError, match="unhashable"):
        jsonable_encoder(
            {_TupleEnum.A: 1},
            custom_encoder={_TupleEnum: lambda e: [1, 2]},
        )

    # Enum whose tuple value contains an unhashable list must still raise TypeError
    with pytest.raises(TypeError, match="unhashable"):
        jsonable_encoder({_UnhashableValueTupleEnum.BAD: 1})

    # Plain non-Enum tuple key still encodes to list and raises TypeError (upstream parity)
    with pytest.raises(TypeError, match="unhashable"):
        jsonable_encoder({(1, 2): 1})
