import cProfile
import pstats
from collections.abc import AsyncIterator
from typing import Any

import fastapi.routing as routing_mod
import pytest
from fastapi import FastAPI
from fastapi._compat import ModelField
from fastapi.exceptions import ResponseValidationError
from fastapi.sse import EventSourceResponse, ServerSentEvent, format_sse_event
from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError


class StreamEvent(BaseModel):
    seq: int
    msg: str


class AliasedEvent(BaseModel):
    model_config = ConfigDict(serialize_by_alias=True)
    event_seq: int = Field(alias="eventSeq")


def test_sse_and_jsonl_streaming_skip_redundant_formatting_and_wrappers() -> None:
    app = FastAPI()
    items = [StreamEvent(seq=i, msg=f"m-{i}") for i in range(30)]

    @app.get("/sse", response_class=EventSourceResponse)
    async def sse_ep() -> AsyncIterator[ServerSentEvent]:
        for item in items:
            yield ServerSentEvent(data=item, event="tick", id=str(item.seq))

    @app.get("/jsonl")
    async def jsonl_ep() -> AsyncIterator[StreamEvent]:
        for item in items:
            yield item

    with TestClient(app) as client:
        # Warmup & wire-format check
        r_sse = client.get("/sse")
        assert r_sse.status_code == 200
        assert r_sse.text.startswith(
            'event: tick\ndata: {"seq":0,"msg":"m-0"}\nid: 0\n\n'
        )
        r_jsonl = client.get("/jsonl")
        assert r_jsonl.status_code == 200
        assert r_jsonl.text.splitlines()[0] == '{"seq":0,"msg":"m-0"}'

        pr_fmt = cProfile.Profile()
        pr_fmt.enable()
        for i in range(50):
            out = format_sse_event(data_str='{"a":1}', event="tick", id=str(i))
            assert out == f'event: tick\ndata: {{"a":1}}\nid: {i}\n\n'.encode()
        pr_fmt.disable()

        pr_sse = cProfile.Profile()
        pr_sse.enable()
        assert client.get("/sse").status_code == 200
        pr_sse.disable()

        pr_jsonl = cProfile.Profile()
        pr_jsonl.enable()
        assert client.get("/jsonl").status_code == 200
        pr_jsonl.disable()

    ps_fmt: Any = pstats.Stats(pr_fmt)
    forbidden_fmt = {
        "_split_sse_lines",
        "_check_event_single_line",
        "_check_id_valid",
        "_check_single_line",
    }
    observed_fmt: dict[str, int] = {}
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps_fmt.stats.items():
        if filename.endswith("sse.py") and funcname in forbidden_fmt:
            observed_fmt[funcname] = observed_fmt.get(funcname, 0) + nc
    assert observed_fmt == {}, (
        f"Unexpected format_sse_event helper calls: {observed_fmt}"
    )

    ps_sse: Any = pstats.Stats(pr_sse)
    sse_dump_calls = 0
    sse_fmt_calls = 0
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps_sse.stats.items():
        if funcname == "model_dump_json":
            sse_dump_calls += nc
        if filename.endswith("sse.py") and funcname == "format_sse_event":
            sse_fmt_calls += nc
    assert sse_dump_calls == 0, (
        f"Expected 0 model_dump_json calls, got {sse_dump_calls}"
    )
    assert sse_fmt_calls == 0, f"Expected 0 format_sse_event calls, got {sse_fmt_calls}"

    ps_jsonl: Any = pstats.Stats(pr_jsonl)
    mf_validate_calls = 0
    mf_serialize_calls = 0
    for (filename, _lineno, funcname), (
        _cc,
        nc,
        _tt,
        _ct,
        _callers,
    ) in ps_jsonl.stats.items():
        if filename.endswith("v2.py") and funcname == "validate":
            mf_validate_calls += nc
        if filename.endswith("v2.py") and funcname == "serialize_json":
            mf_serialize_calls += nc
    assert mf_validate_calls == 0, (
        f"Expected 0 ModelField.validate calls on JSONL, got {mf_validate_calls}"
    )
    assert mf_serialize_calls == 0, (
        f"Expected 0 ModelField.serialize_json calls on JSONL, got {mf_serialize_calls}"
    )


def test_sse_formatting_edge_cases_utf8_aliases_and_errors() -> None:
    # Single-line combinations + UTF-8
    assert format_sse_event(data_str="hello") == b"data: hello\n\n"
    assert format_sse_event(data_str="hello", event="消息") == (
        "event: 消息\ndata: hello\n\n".encode()
    )
    assert format_sse_event(data_str="hello", id="id-中文") == (
        "data: hello\nid: id-中文\n\n".encode()
    )
    assert format_sse_event(data_str="hello", event="ev", id="1") == (
        b"event: ev\ndata: hello\nid: 1\n\n"
    )
    assert format_sse_event(
        data_str="line1\r\nline2\rline3\n",
        event="ev",
        id="2",
        retry=500,
        comment="c1\nc2",
    ) == (
        b": c1\n: c2\nevent: ev\ndata: line1\ndata: line2\ndata: line3\ndata: \n"
        b"id: 2\nretry: 500\n\n"
    )

    # Validation errors preserved identically
    with pytest.raises(ValueError, match="single line"):
        format_sse_event(data_str="x", event="bad\nevent")
    with pytest.raises(ValueError, match="null characters"):
        format_sse_event(data_str="x", event="bad\0event")
    with pytest.raises(ValueError, match="single line"):
        format_sse_event(data_str="x", id="bad\rid")
    with pytest.raises(ValueError, match="null characters"):
        format_sse_event(data_str="x", id="bad\0id")
    with pytest.raises(ValueError, match="non-negative integer"):
        format_sse_event(data_str="x", retry=-1)

    app = FastAPI()

    @app.get("/sse-mixed", response_class=EventSourceResponse)
    async def sse_mixed() -> AsyncIterator[ServerSentEvent]:
        yield ServerSentEvent(data=AliasedEvent(eventSeq=9), event="alias", id="a1")
        yield ServerSentEvent(
            data=StreamEvent(seq=1, msg="你好"), event="事件", id="编号1"
        )
        yield ServerSentEvent(
            data=StreamEvent(seq=2, msg="x"), retry=100, comment="ping"
        )
        yield ServerSentEvent(raw_data="a\nb", event="raw")
        yield ServerSentEvent(data={"k": "v"}, id="d1")

    @app.get("/sse-mutated-invalid", response_class=EventSourceResponse)
    async def sse_mutated_invalid() -> AsyncIterator[ServerSentEvent]:
        ev = ServerSentEvent(data=StreamEvent(seq=1, msg="ok"), event="ok")
        ev.event = "bad\nline"
        yield ev

    @app.get("/jsonl-invalid")
    async def jsonl_invalid() -> AsyncIterator[StreamEvent]:
        bad_payload: Any = {"seq": "not-an-int", "msg": "bad"}
        yield bad_payload

    with TestClient(app) as client:
        r = client.get("/sse-mixed")
        assert r.status_code == 200
        expected = (
            'event: alias\ndata: {"eventSeq":9}\nid: a1\n\n'
            'event: 事件\ndata: {"seq":1,"msg":"你好"}\nid: 编号1\n\n'
            ': ping\ndata: {"seq":2,"msg":"x"}\nretry: 100\n\n'
            "event: raw\ndata: a\ndata: b\n\n"
            'data: {"k": "v"}\nid: d1\n\n'
        )
        assert r.text == expected

        with pytest.raises(ExceptionGroup) as eg_info:
            client.get("/sse-mutated-invalid")
        assert len(eg_info.value.exceptions) == 1
        assert isinstance(eg_info.value.exceptions[0], ValueError)
        assert "single line" in str(eg_info.value.exceptions[0])

        with pytest.raises(ResponseValidationError) as exc_info:
            client.get("/jsonl-invalid")
        assert exc_info.value.errors()[0]["loc"] == ("response", "seq")
        assert not isinstance(exc_info.value.__context__, ValidationError)


def test_sse_and_stream_monkeypatch_and_subclass_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    custom_dump_hits: list[int] = []

    class CustomDumpEvent(BaseModel):
        seq: int

        def model_dump_json(self, *args: Any, **kwargs: Any) -> str:
            custom_dump_hits.append(self.seq)
            return super().model_dump_json(*args, **kwargs)

    @app.get("/sse-custom", response_class=EventSourceResponse)
    async def sse_custom() -> AsyncIterator[ServerSentEvent]:
        yield ServerSentEvent(data=CustomDumpEvent(seq=11), event="c")

    @app.get("/sse-std", response_class=EventSourceResponse)
    async def sse_std() -> AsyncIterator[ServerSentEvent]:
        yield ServerSentEvent(data=StreamEvent(seq=1, msg="s"), event="e")

    @app.get("/sse-plain", response_class=EventSourceResponse)
    async def sse_plain() -> AsyncIterator[StreamEvent]:
        yield StreamEvent(seq=2, msg="p")

    @app.get("/jsonl-std")
    async def jsonl_std() -> AsyncIterator[StreamEvent]:
        yield StreamEvent(seq=1, msg="s")

    with TestClient(app) as client:
        # Subclass overriding model_dump_json must be invoked
        r = client.get("/sse-custom")
        assert r.status_code == 200
        assert r.text == 'event: c\ndata: {"seq":11}\n\n'
        assert custom_dump_hits == [11]

        # Monkeypatching routing.format_sse_event falls back for BOTH ServerSentEvent and plain items
        fmt_hits: list[tuple[str | None, str | None]] = []
        orig_fmt = routing_mod.format_sse_event

        def spy_fmt(**kwargs: Any) -> bytes:
            fmt_hits.append((kwargs.get("event"), kwargs.get("data_str")))
            return orig_fmt(**kwargs)

        monkeypatch.setattr(routing_mod, "format_sse_event", spy_fmt)
        assert client.get("/sse-std").status_code == 200
        assert client.get("/sse-plain").status_code == 200
        assert fmt_hits == [
            ("e", '{"seq":1,"msg":"s"}'),
            (None, '{"seq":2,"msg":"p"}'),
        ]
        monkeypatch.undo()

        # Monkeypatching BaseModel.model_dump_json falls back
        bm_hits: list[bool] = []
        orig_bm_dump = BaseModel.model_dump_json

        def spy_bm_dump(self: BaseModel, *args: Any, **kwargs: Any) -> str:
            bm_hits.append(True)
            return orig_bm_dump(self, *args, **kwargs)

        monkeypatch.setattr(BaseModel, "model_dump_json", spy_bm_dump)
        assert client.get("/sse-std").status_code == 200
        assert bm_hits == [True]
        monkeypatch.undo()

        # Monkeypatching TypeAdapter.{validate_python,dump_json} & ModelField.{validate,serialize_json}
        ta_val_hits: list[bool] = []
        orig_ta_val = TypeAdapter.validate_python

        def spy_ta_val(self: Any, *args: Any, **kwargs: Any) -> Any:
            ta_val_hits.append(True)
            return orig_ta_val(self, *args, **kwargs)

        monkeypatch.setattr(TypeAdapter, "validate_python", spy_ta_val)
        assert client.get("/jsonl-std").status_code == 200
        assert ta_val_hits == [True]
        monkeypatch.undo()

        ta_hits: list[bool] = []
        orig_ta_dump = TypeAdapter.dump_json

        def spy_ta_dump(self: Any, *args: Any, **kwargs: Any) -> bytes:
            ta_hits.append(True)
            return orig_ta_dump(self, *args, **kwargs)

        monkeypatch.setattr(TypeAdapter, "dump_json", spy_ta_dump)
        assert client.get("/jsonl-std").status_code == 200
        assert ta_hits == [True]
        monkeypatch.undo()

        mf_hits: list[bool] = []
        orig_mf_val = ModelField.validate

        def spy_mf_val(self: ModelField, *args: Any, **kwargs: Any) -> Any:
            mf_hits.append(True)
            return orig_mf_val(self, *args, **kwargs)

        monkeypatch.setattr(ModelField, "validate", spy_mf_val)
        assert client.get("/jsonl-std").status_code == 200
        assert mf_hits == [True]
        monkeypatch.undo()

        mf_ser_hits: list[bool] = []
        orig_mf_ser = ModelField.serialize_json

        def spy_mf_ser(self: ModelField, *args: Any, **kwargs: Any) -> bytes:
            mf_ser_hits.append(True)
            return orig_mf_ser(self, *args, **kwargs)

        monkeypatch.setattr(ModelField, "serialize_json", spy_mf_ser)
        assert client.get("/jsonl-std").status_code == 200
        assert mf_ser_hits == [True]
