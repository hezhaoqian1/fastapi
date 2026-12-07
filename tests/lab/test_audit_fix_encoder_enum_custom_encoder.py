"""R3 4-Pillar Audit Defect #3 [P2] RED -> GREEN regression lock:
`jsonable_encoder` must NOT apply `custom_encoder` for primitive types (e.g.
`{str: ...}`, `{int: ...}`) to an `Enum`'s primitive `.value` when the `Enum`
class itself is not matched by `custom_encoder`, matching upstream `05e6df7`
(`if isinstance(obj, Enum): return obj.value`).

Meanwhile, matching the `Enum` type itself in `custom_encoder` and recursively
encoding non-primitive `Enum.value`s (e.g. `datetime.date`) remain intact.
"""

import datetime
from collections.abc import Callable
from enum import Enum, IntEnum, StrEnum
from typing import Any

from fastapi.encoders import jsonable_encoder


class _PlainStrEnum(Enum):
    S = "hello"
    N = 42
    F = 3.5
    B = True
    NONE = None


class _MyStrEnum(StrEnum):
    S = "hello"


class _MyIntEnum(IntEnum):
    N = 7


class _DateEnum(Enum):
    DAY = datetime.date(2026, 6, 15)


def test_audit_fix_encoder_primitive_enum_value_not_hijacked_by_custom_encoder() -> (
    None
):
    custom: dict[Any, Callable[[Any], Any]] = {
        str: lambda s: s.upper(),
        int: lambda i: i + 100,
        float: lambda f: f * 10.0,
        bool: lambda b: not b,
        type(None): lambda _: "NONE",
    }

    assert jsonable_encoder(_PlainStrEnum.S, custom_encoder=custom) == "hello"
    assert jsonable_encoder(_PlainStrEnum.N, custom_encoder=custom) == 42
    assert jsonable_encoder(_PlainStrEnum.F, custom_encoder=custom) == 3.5
    assert jsonable_encoder(_PlainStrEnum.B, custom_encoder=custom) is True
    assert jsonable_encoder(_PlainStrEnum.NONE, custom_encoder=custom) is None

    # Direct Enum match in custom_encoder still takes precedence
    assert (
        jsonable_encoder(
            _PlainStrEnum.S,
            custom_encoder={_PlainStrEnum: lambda e: f"ENUM:{e.name}", str: str.upper},
        )
        == "ENUM:S"
    )

    # StrEnum/IntEnum: isinstance(obj, str/int) matches custom_encoder={str/int} BEFORE Enum
    # just like upstream 05e6df7 (custom_encoder is checked first at top of jsonable_encoder)
    assert jsonable_encoder(_MyStrEnum.S, custom_encoder={str: str.upper}) == "HELLO"
    assert jsonable_encoder(_MyIntEnum.N, custom_encoder={int: lambda i: i + 1}) == 8

    # Non-primitive Enum.value still encodes recursively with custom_encoder
    assert (
        jsonable_encoder(
            _DateEnum.DAY,
            custom_encoder={datetime.date: lambda d: d.strftime("%Y%m%d")},
        )
        == "20260615"
    )
