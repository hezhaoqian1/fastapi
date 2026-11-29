import dataclasses
import datetime
import gc
import threading
import weakref
from decimal import Decimal
from enum import Enum
from typing import Any, ClassVar
from uuid import UUID

import pytest
from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel


class _Status(Enum):
    ACTIVE = "active"
    ARCHIVED = "archived"


class _NestedModel(BaseModel):
    label: str
    score: int


@dataclasses.dataclass
class _TagDC:
    key: str
    value: str


@dataclasses.dataclass(slots=True, frozen=True)
class _SlottedItemDC:
    item_id: UUID
    price: Decimal
    created_at: datetime.datetime
    status: _Status
    tags: list[_TagDC]
    meta: dict[str, Any]
    model: _NestedModel
    cls_const: ClassVar[str] = "ignored"
    init_only: dataclasses.InitVar[int] = 0


@dataclasses.dataclass
class _WithSaFieldDC:
    name: str
    _sa_state: str = "secret"


def test_pr21_dataclass_single_pass_encoding_exact_parity() -> None:
    uid = UUID("12345678-1234-5678-1234-567812345678")
    now = datetime.datetime(2026, 11, 29, 12, 30, 0, tzinfo=datetime.UTC)
    item = _SlottedItemDC(
        item_id=uid,
        price=Decimal("19.95"),
        created_at=now,
        status=_Status.ACTIVE,
        tags=[_TagDC("env", "prod"), _TagDC("tier", "gold")],
        meta={"count": 3, "nested": _TagDC("k", "v")},
        model=_NestedModel(label="m1", score=99),
        init_only=42,
    )

    encoded = jsonable_encoder(item)
    assert encoded == {
        "item_id": str(uid),
        "price": 19.95,
        "created_at": now.isoformat(),
        "status": "active",
        "tags": [{"key": "env", "value": "prod"}, {"key": "tier", "value": "gold"}],
        "meta": {"count": 3, "nested": {"key": "k", "value": "v"}},
        "model": {"label": "m1", "score": 99},
    }
    assert "cls_const" not in encoded
    assert "init_only" not in encoded

    # List of dataclasses
    encoded_list = jsonable_encoder([item, _TagDC("a", "b")])
    assert encoded_list == [encoded, {"key": "a", "value": "b"}]

    # Dataclass class itself (not an instance) is NOT encoded as an instance
    with pytest.raises(ValueError):
        jsonable_encoder(_TagDC)


def test_pr21_dataclass_sa_fields_include_exclude_and_custom_dict_encoder() -> None:
    obj = _WithSaFieldDC(name="alice", _sa_state="internal")

    assert jsonable_encoder(obj, sqlalchemy_safe=True) == {"name": "alice"}
    assert jsonable_encoder(obj, sqlalchemy_safe=False) == {
        "name": "alice",
        "_sa_state": "internal",
    }
    assert jsonable_encoder(obj, include={"name"}) == {"name": "alice"}
    assert jsonable_encoder(obj, exclude={"name"}, sqlalchemy_safe=False) == {
        "_sa_state": "internal"
    }

    # custom_encoder targeting dict MUST still intercept dataclass-derived dict
    assert (
        jsonable_encoder(
            _TagDC("k", "v"),
            custom_encoder={dict: lambda d: f"DICT:{sorted(d.items())}"},
        )
        == "DICT:[('key', 'k'), ('value', 'v')]"
    )

    # exclude_none works identically on dataclasses
    @dataclasses.dataclass
    class _OptDC:
        a: str
        b: str | None = None

    assert jsonable_encoder(_OptDC(a="ok", b=None), exclude_none=True) == {"a": "ok"}


def test_pr21_dynamic_self_referential_dataclasses_gc_and_thread_safety() -> None:
    cls_refs: list[weakref.ref[Any]] = []
    for i in range(50):

        @dataclasses.dataclass
        class _SelfRefNode:
            val: int
            nxt: Any = None

        # Resolve annotations so __dataclass_fields__ holds a direct reference to _SelfRefNode
        _SelfRefNode.__dataclass_fields__["nxt"].type = _SelfRefNode | None
        node = _SelfRefNode(val=i, nxt=_SelfRefNode(val=i + 1))
        assert jsonable_encoder(node) == {"val": i, "nxt": {"val": i + 1, "nxt": None}}
        cls_refs.append(weakref.ref(_SelfRefNode))

    del _SelfRefNode, node
    gc.collect()
    gc.collect()
    assert sum(1 for r in cls_refs if r() is not None) == 0

    # 8-thread concurrent encoding + dynamic dataclass creation
    errors: list[BaseException] = []

    def _worker(tid: int) -> None:
        try:
            for j in range(100):
                res = jsonable_encoder(_TagDC(f"k{tid}", f"v{j}"))
                assert res == {"key": f"k{tid}", "value": f"v{j}"}
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(t,)) for t in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []


def test_pr21_non_weakrefable_unhashable_metaclass_and_in_place_fields_reorder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import fastapi.encoders as encoders_mod

    class _UnhashableMeta(type):
        def __eq__(cls, other: object) -> bool:
            return cls is other

    @dataclasses.dataclass
    class _UnhashableDC(metaclass=_UnhashableMeta):
        x: int
        y: str

    # _get_dataclass_field_names must gracefully handle unhashable / non-weakrefable classes
    names, can_fast = encoders_mod._get_dataclass_field_names(
        _UnhashableDC, _UnhashableDC.__dataclass_fields__
    )
    assert names == ("x", "y")
    assert can_fast is True

    # Simulate a hashable but non-weakrefable C metaclass (WeakKeyDictionary raises TypeError)
    @dataclasses.dataclass
    class _NonWeakrefDC:
        x: int
        y: str

    class _RejectingWeakDict:
        def get(self, _key: Any) -> Any:
            raise TypeError("cannot create weak reference")

        def __setitem__(self, _key: Any, _value: Any) -> None:
            raise TypeError("cannot create weak reference")

    monkeypatch.setattr(encoders_mod, "_dataclass_fields_cache", _RejectingWeakDict())
    assert jsonable_encoder(_NonWeakrefDC(x=1, y="ok")) == {"x": 1, "y": "ok"}
    assert jsonable_encoder([_NonWeakrefDC(x=2, y="hi")]) == [{"x": 2, "y": "hi"}]
    monkeypatch.undo()

    # In-place reorder / key swap of __dataclass_fields__ keeping same length
    @dataclasses.dataclass
    class _MutableFieldsDC:
        a: int
        b: int

    inst = _MutableFieldsDC(a=1, b=2)
    assert list(jsonable_encoder(inst).keys()) == ["a", "b"]

    fields_map = _MutableFieldsDC.__dataclass_fields__
    field_a = fields_map.pop("a")
    fields_map["a"] = field_a
    assert list(jsonable_encoder(inst).keys()) == ["b", "a"]
