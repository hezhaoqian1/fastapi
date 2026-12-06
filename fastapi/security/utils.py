import http.cookies
import types
from collections.abc import Sequence
from typing import Any
from urllib.parse import parse_qsl

from starlette.datastructures import Headers, QueryParams
from starlette.requests import HTTPConnection, Request
from starlette.websockets import WebSocket

_DEFAULT_QUERY_PARAMS = QueryParams
_DEFAULT_QUERY_PARAMS_INIT: Any = QueryParams.__init__
_DEFAULT_QUERY_PARAMS_GET: Any = QueryParams.get
_DEFAULT_QUERY_PARAMS_GETITEM: Any = QueryParams.__getitem__
_DEFAULT_QUERY_PARAMS_GETLIST: Any = QueryParams.getlist
_DEFAULT_HTTP_CONN_QUERY_PARAMS: Any = HTTPConnection.query_params
_DEFAULT_PARSE_QSL: Any = parse_qsl
_STARLETTE_DS_NS: dict[str, Any] = (
    _DEFAULT_QUERY_PARAMS_INIT.__globals__
    if isinstance(_DEFAULT_QUERY_PARAMS_INIT, types.FunctionType)
    else {}
)
_STARLETTE_REQ_QP_NS: dict[str, Any] = (
    _DEFAULT_HTTP_CONN_QUERY_PARAMS.fget.__globals__
    if isinstance(_DEFAULT_HTTP_CONN_QUERY_PARAMS, property)
    and isinstance(_DEFAULT_HTTP_CONN_QUERY_PARAMS.fget, types.FunctionType)
    else {}
)
_HTTP_COOKIES_NS: dict[str, Any] = http.cookies.__dict__
_SAMPLE_QP = QueryParams(b"a=1&b=2&a=3")
_CAN_FAST_QUERY_PARAMS: bool = (
    QueryParams.__module__ == "starlette.datastructures"
    and isinstance(_DEFAULT_QUERY_PARAMS_INIT, types.FunctionType)
    and _DEFAULT_QUERY_PARAMS_INIT.__qualname__ == "QueryParams.__init__"
    and not hasattr(_DEFAULT_QUERY_PARAMS_INIT, "__wrapped__")
    and isinstance(_DEFAULT_QUERY_PARAMS_GET, types.FunctionType)
    and _DEFAULT_QUERY_PARAMS_GET.__module__ == "collections.abc"
    and _DEFAULT_QUERY_PARAMS_GET.__qualname__ == "Mapping.get"
    and not hasattr(_DEFAULT_QUERY_PARAMS_GET, "__wrapped__")
    and isinstance(_DEFAULT_QUERY_PARAMS_GETITEM, types.FunctionType)
    and _DEFAULT_QUERY_PARAMS_GETITEM.__module__ == "starlette.datastructures"
    and _DEFAULT_QUERY_PARAMS_GETITEM.__qualname__ == "ImmutableMultiDict.__getitem__"
    and not hasattr(_DEFAULT_QUERY_PARAMS_GETITEM, "__wrapped__")
    and isinstance(_DEFAULT_PARSE_QSL, types.FunctionType)
    and _DEFAULT_PARSE_QSL.__module__ == "urllib.parse"
    and _DEFAULT_PARSE_QSL.__qualname__ == "parse_qsl"
    and not hasattr(_DEFAULT_PARSE_QSL, "__wrapped__")
    and isinstance(_DEFAULT_HTTP_CONN_QUERY_PARAMS, property)
    and isinstance(_DEFAULT_HTTP_CONN_QUERY_PARAMS.fget, types.FunctionType)
    and _DEFAULT_HTTP_CONN_QUERY_PARAMS.fget.__qualname__
    == "HTTPConnection.query_params"
    and not hasattr(_DEFAULT_HTTP_CONN_QUERY_PARAMS.fget, "__wrapped__")
    and _STARLETTE_DS_NS.get("__name__") == "starlette.datastructures"
    and _STARLETTE_DS_NS.get("parse_qsl") is _DEFAULT_PARSE_QSL
    and _STARLETTE_REQ_QP_NS.get("__name__") == "starlette.requests"
    and _STARLETTE_REQ_QP_NS.get("QueryParams") is _DEFAULT_QUERY_PARAMS
    and _SAMPLE_QP.__dict__
    == {
        "_dict": {"a": "3", "b": "2"},
        "_list": [("a", "1"), ("b", "2"), ("a", "3")],
    }
)
del _SAMPLE_QP

_DEFAULT_HEADERS = Headers
_DEFAULT_HEADERS_INIT: Any = Headers.__init__
_DEFAULT_HEADERS_GETITEM: Any = Headers.__getitem__
_DEFAULT_HEADERS_GETLIST: Any = Headers.getlist
_DEFAULT_HEADERS_GET: Any = Headers.get
_DEFAULT_HTTP_CONN_HEADERS: Any = HTTPConnection.headers
_DEFAULT_HTTP_CONN_COOKIES: Any = HTTPConnection.cookies
_DEFAULT_COOKIE_PARSER: Any = _STARLETTE_REQ_QP_NS.get("cookie_parser")
_DEFAULT_HTTP_COOKIES_UNQUOTE: Any = _HTTP_COOKIES_NS.get("_unquote")
_SAMPLE_HEADERS = Headers(raw=[(b"a", b"1")])
_CAN_FAST_HEADERS: bool = (
    Headers.__module__ == "starlette.datastructures"
    and isinstance(_DEFAULT_HEADERS_INIT, types.FunctionType)
    and _DEFAULT_HEADERS_INIT.__module__ == "starlette.datastructures"
    and _DEFAULT_HEADERS_INIT.__qualname__ == "Headers.__init__"
    and not hasattr(_DEFAULT_HEADERS_INIT, "__wrapped__")
    and isinstance(_DEFAULT_HEADERS_GETITEM, types.FunctionType)
    and _DEFAULT_HEADERS_GETITEM.__module__ == "starlette.datastructures"
    and _DEFAULT_HEADERS_GETITEM.__qualname__ == "Headers.__getitem__"
    and not hasattr(_DEFAULT_HEADERS_GETITEM, "__wrapped__")
    and isinstance(_DEFAULT_HEADERS_GETLIST, types.FunctionType)
    and _DEFAULT_HEADERS_GETLIST.__module__ == "starlette.datastructures"
    and _DEFAULT_HEADERS_GETLIST.__qualname__ == "Headers.getlist"
    and not hasattr(_DEFAULT_HEADERS_GETLIST, "__wrapped__")
    and isinstance(_DEFAULT_HEADERS_GET, types.FunctionType)
    and _DEFAULT_HEADERS_GET.__module__ == "collections.abc"
    and _DEFAULT_HEADERS_GET.__qualname__ == "Mapping.get"
    and not hasattr(_DEFAULT_HEADERS_GET, "__wrapped__")
    and isinstance(_DEFAULT_HTTP_CONN_HEADERS, property)
    and isinstance(_DEFAULT_HTTP_CONN_HEADERS.fget, types.FunctionType)
    and _DEFAULT_HTTP_CONN_HEADERS.fget.__module__ == "starlette.requests"
    and _DEFAULT_HTTP_CONN_HEADERS.fget.__qualname__ == "HTTPConnection.headers"
    and not hasattr(_DEFAULT_HTTP_CONN_HEADERS.fget, "__wrapped__")
    and _STARLETTE_REQ_QP_NS.get("Headers") is _DEFAULT_HEADERS
    and _SAMPLE_HEADERS.__dict__ == {"_list": [(b"a", b"1")]}
)
del _SAMPLE_HEADERS
_CAN_FAST_COOKIES: bool = (
    _CAN_FAST_HEADERS
    and isinstance(_DEFAULT_HTTP_CONN_COOKIES, property)
    and isinstance(_DEFAULT_HTTP_CONN_COOKIES.fget, types.FunctionType)
    and _DEFAULT_HTTP_CONN_COOKIES.fget.__module__ == "starlette.requests"
    and _DEFAULT_HTTP_CONN_COOKIES.fget.__qualname__ == "HTTPConnection.cookies"
    and not hasattr(_DEFAULT_HTTP_CONN_COOKIES.fget, "__wrapped__")
    and isinstance(_DEFAULT_COOKIE_PARSER, types.FunctionType)
    and _DEFAULT_COOKIE_PARSER.__module__ == "starlette.requests"
    and _DEFAULT_COOKIE_PARSER.__qualname__ == "cookie_parser"
    and not hasattr(_DEFAULT_COOKIE_PARSER, "__wrapped__")
    and _STARLETTE_REQ_QP_NS.get("http_cookies") is http.cookies
    and isinstance(_DEFAULT_HTTP_COOKIES_UNQUOTE, types.FunctionType)
    and _DEFAULT_HTTP_COOKIES_UNQUOTE.__module__ == "http.cookies"
    and _DEFAULT_HTTP_COOKIES_UNQUOTE.__qualname__ == "_unquote"
    and not hasattr(_DEFAULT_HTTP_COOKIES_UNQUOTE, "__wrapped__")
)


def _get_raw_headers_fast(
    request: HTTPConnection,
) -> Sequence[tuple[bytes, bytes]] | None:
    req_type = type(request)
    if (
        req_type is not Request
        and req_type is not WebSocket
        and req_type is not HTTPConnection
    ):
        return None
    if not _CAN_FAST_HEADERS:
        return None
    try:
        if not (
            Headers is _DEFAULT_HEADERS
            and req_type.headers is _DEFAULT_HTTP_CONN_HEADERS
            and _DEFAULT_HEADERS.__init__ is _DEFAULT_HEADERS_INIT
            and _DEFAULT_HEADERS.__getitem__ is _DEFAULT_HEADERS_GETITEM
            and _DEFAULT_HEADERS.getlist is _DEFAULT_HEADERS_GETLIST
            and _DEFAULT_HEADERS.get is _DEFAULT_HEADERS_GET
            and _STARLETTE_REQ_QP_NS["Headers"] is _DEFAULT_HEADERS
        ):
            return None
        req_dict = request.__dict__
        if "_headers" in req_dict:
            hdr_obj = req_dict["_headers"]
            if (
                type(hdr_obj) is not _DEFAULT_HEADERS
                or "get" in hdr_obj.__dict__
                or "getlist" in hdr_obj.__dict__
                or "__getitem__" in hdr_obj.__dict__
            ):
                return None
            cached_hdrs: Sequence[tuple[bytes, bytes]] = hdr_obj._list
            return cached_hdrs
        scope = request.scope
        if type(scope) is not dict:
            return None
        raw_h = scope["headers"]
    except KeyError:
        return None
    raw_type = type(raw_h)
    if raw_type is not list and raw_type is not tuple:
        return None
    raw_seq: Sequence[tuple[bytes, bytes]] = raw_h
    return raw_seq


def _get_header_value_fast(
    request: HTTPConnection,
    key_bytes: bytes,
    key_str: str,
) -> str | None:
    req_type = type(request)
    if (
        (req_type is Request or req_type is WebSocket or req_type is HTTPConnection)
        and _CAN_FAST_HEADERS
        and Headers is _DEFAULT_HEADERS
        and req_type.headers is _DEFAULT_HTTP_CONN_HEADERS
        and _DEFAULT_HEADERS.__init__ is _DEFAULT_HEADERS_INIT
        and _DEFAULT_HEADERS.__getitem__ is _DEFAULT_HEADERS_GETITEM
        and _DEFAULT_HEADERS.getlist is _DEFAULT_HEADERS_GETLIST
        and _DEFAULT_HEADERS.get is _DEFAULT_HEADERS_GET
    ):
        try:
            if _STARLETTE_REQ_QP_NS["Headers"] is _DEFAULT_HEADERS:
                req_dict = request.__dict__
                if "_headers" in req_dict:
                    hdr_obj = req_dict["_headers"]
                    if (
                        type(hdr_obj) is _DEFAULT_HEADERS
                        and "get" not in hdr_obj.__dict__
                        and "getlist" not in hdr_obj.__dict__
                        and "__getitem__" not in hdr_obj.__dict__
                    ):
                        for k, v in hdr_obj._list:
                            if k == key_bytes:
                                return v.decode("latin-1")
                        return None
                else:
                    scope = request.scope
                    if type(scope) is dict:
                        raw_h = scope["headers"]
                        raw_type = type(raw_h)
                        if raw_type is list or raw_type is tuple:
                            for k, v in raw_h:
                                if k == key_bytes:
                                    decoded_hdr: str = v.decode("latin-1")
                                    return decoded_hdr
                            return None
        except KeyError:
            pass
    return request.headers.get(key_str)


def _can_get_cookies_fast(request: HTTPConnection) -> bool:
    req_type = type(request)
    if (
        (req_type is Request or req_type is WebSocket or req_type is HTTPConnection)
        and _CAN_FAST_COOKIES
        and req_type.cookies is _DEFAULT_HTTP_CONN_COOKIES
    ):
        req_dict = request.__dict__
        if "_cookies" in req_dict:
            return type(req_dict["_cookies"]) is dict
        if (
            Headers is _DEFAULT_HEADERS
            and req_type.headers is _DEFAULT_HTTP_CONN_HEADERS
            and _DEFAULT_HEADERS.__init__ is _DEFAULT_HEADERS_INIT
            and _DEFAULT_HEADERS.__getitem__ is _DEFAULT_HEADERS_GETITEM
            and _DEFAULT_HEADERS.getlist is _DEFAULT_HEADERS_GETLIST
            and _DEFAULT_HEADERS.get is _DEFAULT_HEADERS_GET
        ):
            try:
                if (
                    _STARLETTE_REQ_QP_NS["cookie_parser"] is _DEFAULT_COOKIE_PARSER
                    and _STARLETTE_REQ_QP_NS["http_cookies"] is http.cookies
                    and _HTTP_COOKIES_NS["_unquote"] is _DEFAULT_HTTP_COOKIES_UNQUOTE
                    and _STARLETTE_REQ_QP_NS["Headers"] is _DEFAULT_HEADERS
                ):
                    if "_headers" in req_dict:
                        hdr_obj = req_dict["_headers"]
                        return (
                            type(hdr_obj) is _DEFAULT_HEADERS
                            and "get" not in hdr_obj.__dict__
                            and "getlist" not in hdr_obj.__dict__
                            and "__getitem__" not in hdr_obj.__dict__
                        )
                    scope = request.scope
                    if type(scope) is dict:
                        cand = scope["headers"]
                        cand_type = type(cand)
                        return cand_type is list or cand_type is tuple
            except KeyError:
                pass
    return False


def _get_cookies_fast(request: HTTPConnection) -> dict[str, str]:
    req_type = type(request)
    if (
        (req_type is Request or req_type is WebSocket or req_type is HTTPConnection)
        and _CAN_FAST_COOKIES
        and req_type.cookies is _DEFAULT_HTTP_CONN_COOKIES
    ):
        req_dict = request.__dict__
        if "_cookies" in req_dict:
            cached_cookies: dict[str, str] = req_dict["_cookies"]
            return cached_cookies
        if (
            Headers is _DEFAULT_HEADERS
            and req_type.headers is _DEFAULT_HTTP_CONN_HEADERS
            and _DEFAULT_HEADERS.__init__ is _DEFAULT_HEADERS_INIT
            and _DEFAULT_HEADERS.__getitem__ is _DEFAULT_HEADERS_GETITEM
            and _DEFAULT_HEADERS.getlist is _DEFAULT_HEADERS_GETLIST
            and _DEFAULT_HEADERS.get is _DEFAULT_HEADERS_GET
        ):
            try:
                if (
                    _STARLETTE_REQ_QP_NS["cookie_parser"] is _DEFAULT_COOKIE_PARSER
                    and _STARLETTE_REQ_QP_NS["http_cookies"] is http.cookies
                    and _HTTP_COOKIES_NS["_unquote"] is _DEFAULT_HTTP_COOKIES_UNQUOTE
                    and _STARLETTE_REQ_QP_NS["Headers"] is _DEFAULT_HEADERS
                ):
                    raw_h: Sequence[tuple[bytes, bytes]] | None = None
                    if "_headers" in req_dict:
                        hdr_obj = req_dict["_headers"]
                        if (
                            type(hdr_obj) is _DEFAULT_HEADERS
                            and "get" not in hdr_obj.__dict__
                            and "getlist" not in hdr_obj.__dict__
                            and "__getitem__" not in hdr_obj.__dict__
                        ):
                            raw_h = hdr_obj._list
                    else:
                        scope = request.scope
                        if type(scope) is dict:
                            cand = scope["headers"]
                            cand_type = type(cand)
                            if cand_type is list or cand_type is tuple:
                                raw_h = cand
                    if raw_h is not None:
                        cookies: dict[str, str] = {}
                        for k, v in raw_h:
                            if k == b"cookie":
                                s = v.decode("latin-1")
                                if ";" in s:
                                    for chunk in s.split(";"):
                                        ck, sep, cv = chunk.partition("=")
                                        if not sep:
                                            ck, cv = "", ck
                                        ck = ck.strip()
                                        cv = cv.strip()
                                        if ck or cv:
                                            if (
                                                cv
                                                and cv[0] == '"'
                                                and cv[-1] == '"'
                                                and len(cv) >= 2
                                            ):
                                                cv = _DEFAULT_HTTP_COOKIES_UNQUOTE(cv)
                                            cookies[ck] = cv
                                else:
                                    ck, sep, cv = s.partition("=")
                                    if not sep:
                                        ck, cv = "", ck
                                    ck = ck.strip()
                                    cv = cv.strip()
                                    if ck or cv:
                                        if (
                                            cv
                                            and cv[0] == '"'
                                            and cv[-1] == '"'
                                            and len(cv) >= 2
                                        ):
                                            cv = _DEFAULT_HTTP_COOKIES_UNQUOTE(cv)
                                        cookies[ck] = cv
                        req_dict["_cookies"] = cookies
                        return cookies
            except KeyError:
                pass
    return request.cookies


def _get_query_params_fast(request: HTTPConnection) -> QueryParams:
    req_type = type(request)
    if (
        (req_type is Request or req_type is WebSocket or req_type is HTTPConnection)
        and _CAN_FAST_QUERY_PARAMS
        and req_type.query_params is _DEFAULT_HTTP_CONN_QUERY_PARAMS
    ):
        req_dict = request.__dict__
        if "_query_params" in req_dict:
            cached_qp: QueryParams = req_dict["_query_params"]
            return cached_qp
        if (
            QueryParams is _DEFAULT_QUERY_PARAMS
            and _DEFAULT_QUERY_PARAMS.__init__ is _DEFAULT_QUERY_PARAMS_INIT
        ):
            try:
                if (
                    _STARLETTE_REQ_QP_NS["QueryParams"] is _DEFAULT_QUERY_PARAMS
                    and _STARLETTE_DS_NS["parse_qsl"] is _DEFAULT_PARSE_QSL
                    and type(request.scope) is dict
                ):
                    qs = request.scope["query_string"]
                    if type(qs) is bytes and b"%" not in qs:
                        qs_str = qs.decode("latin-1")
                        if b"+" in qs:
                            qs_str = qs_str.replace("+", " ")
                        if qs_str:
                            if "&" not in qs_str:
                                k, _, v = qs_str.partition("=")
                                pairs = [(k, v)]
                                d = {k: v}
                            else:
                                pairs = []
                                d = {}
                                for part in qs_str.split("&"):
                                    if part:
                                        k, _, v = part.partition("=")
                                        pairs.append((k, v))
                                        d[k] = v
                        else:
                            pairs = []
                            d = {}
                        qp = _DEFAULT_QUERY_PARAMS.__new__(_DEFAULT_QUERY_PARAMS)
                        qp._list = pairs
                        qp._dict = d
                        req_dict["_query_params"] = qp
                        return qp
            except KeyError:
                pass
    return request.query_params


def _get_query_dict_fast(request: HTTPConnection) -> dict[str, str] | None:
    req_type = type(request)
    if (
        (req_type is Request or req_type is WebSocket or req_type is HTTPConnection)
        and _CAN_FAST_QUERY_PARAMS
        and req_type.query_params is _DEFAULT_HTTP_CONN_QUERY_PARAMS
        and _DEFAULT_QUERY_PARAMS.get is _DEFAULT_QUERY_PARAMS_GET
        and _DEFAULT_QUERY_PARAMS.__getitem__ is _DEFAULT_QUERY_PARAMS_GETITEM
    ):
        req_dict = request.__dict__
        if "_query_params" in req_dict:
            qp = req_dict["_query_params"]
            if (
                type(qp) is _DEFAULT_QUERY_PARAMS
                and "get" not in qp.__dict__
                and "__getitem__" not in qp.__dict__
            ):
                qp_dict_cached: dict[str, str] = qp._dict
                return qp_dict_cached
            return None
        if (
            QueryParams is _DEFAULT_QUERY_PARAMS
            and _DEFAULT_QUERY_PARAMS.__init__ is _DEFAULT_QUERY_PARAMS_INIT
        ):
            try:
                if (
                    _STARLETTE_REQ_QP_NS["QueryParams"] is _DEFAULT_QUERY_PARAMS
                    and _STARLETTE_DS_NS["parse_qsl"] is _DEFAULT_PARSE_QSL
                    and type(request.scope) is dict
                ):
                    qs = request.scope["query_string"]
                    if type(qs) is bytes and b"%" not in qs:
                        if qs:
                            qs_str = qs.decode("latin-1")
                            if b"+" in qs:
                                qs_str = qs_str.replace("+", " ")
                            if "&" not in qs_str:
                                k, _, v = qs_str.partition("=")
                                pairs = [(k, v)]
                                d = {k: v}
                            else:
                                pairs = []
                                d = {}
                                for part in qs_str.split("&"):
                                    if part:
                                        k, _, v = part.partition("=")
                                        pairs.append((k, v))
                                        d[k] = v
                        else:
                            pairs = []
                            d = {}
                        qp = _DEFAULT_QUERY_PARAMS.__new__(_DEFAULT_QUERY_PARAMS)
                        qp._list = pairs
                        qp._dict = d
                        req_dict["_query_params"] = qp
                        return d
            except KeyError:
                pass
    qp_fb = _get_query_params_fast(request)
    if (
        _CAN_FAST_QUERY_PARAMS
        and type(qp_fb) is _DEFAULT_QUERY_PARAMS
        and _DEFAULT_QUERY_PARAMS.get is _DEFAULT_QUERY_PARAMS_GET
        and _DEFAULT_QUERY_PARAMS.__getitem__ is _DEFAULT_QUERY_PARAMS_GETITEM
        and "get" not in qp_fb.__dict__
        and "__getitem__" not in qp_fb.__dict__
    ):
        return qp_fb._dict
    return None


def _get_query_params_obj_fast(request: HTTPConnection) -> QueryParams | None:
    req_type = type(request)
    if (
        (req_type is not Request and req_type is not WebSocket)
        or not _CAN_FAST_QUERY_PARAMS
        or req_type.query_params is not _DEFAULT_HTTP_CONN_QUERY_PARAMS
        or _DEFAULT_QUERY_PARAMS.get is not _DEFAULT_QUERY_PARAMS_GET
        or _DEFAULT_QUERY_PARAMS.__getitem__ is not _DEFAULT_QUERY_PARAMS_GETITEM
        or _DEFAULT_QUERY_PARAMS.getlist is not _DEFAULT_QUERY_PARAMS_GETLIST
    ):
        return None
    req_dict = request.__dict__
    if "_query_params" in req_dict:
        qp = req_dict["_query_params"]
    else:
        if (
            QueryParams is _DEFAULT_QUERY_PARAMS
            and _DEFAULT_QUERY_PARAMS.__init__ is _DEFAULT_QUERY_PARAMS_INIT
        ):
            try:
                if (
                    _STARLETTE_REQ_QP_NS["QueryParams"] is _DEFAULT_QUERY_PARAMS
                    and _STARLETTE_DS_NS["parse_qsl"] is _DEFAULT_PARSE_QSL
                    and type(request.scope) is dict
                ):
                    qs = request.scope["query_string"]
                    if type(qs) is bytes and b"%" not in qs:
                        if qs:
                            qs_str = qs.decode("latin-1")
                            if b"+" in qs:
                                qs_str = qs_str.replace("+", " ")
                            if "&" not in qs_str:
                                k, _, v = qs_str.partition("=")
                                pairs = [(k, v)]
                                d = {k: v}
                            else:
                                pairs = []
                                d = {}
                                for part in qs_str.split("&"):
                                    if part:
                                        k, _, v = part.partition("=")
                                        pairs.append((k, v))
                                        d[k] = v
                        else:
                            pairs = []
                            d = {}
                        qp_new = _DEFAULT_QUERY_PARAMS.__new__(_DEFAULT_QUERY_PARAMS)
                        qp_new._list = pairs
                        qp_new._dict = d
                        req_dict["_query_params"] = qp_new
                        return qp_new
            except KeyError:
                pass
        qp = request.query_params
    if (
        type(qp) is _DEFAULT_QUERY_PARAMS
        and "get" not in qp.__dict__
        and "__getitem__" not in qp.__dict__
        and "getlist" not in qp.__dict__
    ):
        return qp
    return None


def _can_get_query_param_value_fast(request: HTTPConnection) -> bool:
    req_type = type(request)
    if (
        (req_type is Request or req_type is WebSocket or req_type is HTTPConnection)
        and _CAN_FAST_QUERY_PARAMS
        and req_type.query_params is _DEFAULT_HTTP_CONN_QUERY_PARAMS
        and _DEFAULT_QUERY_PARAMS.get is _DEFAULT_QUERY_PARAMS_GET
        and _DEFAULT_QUERY_PARAMS.__getitem__ is _DEFAULT_QUERY_PARAMS_GETITEM
    ):
        req_dict = request.__dict__
        if "_query_params" in req_dict:
            qp = req_dict["_query_params"]
            return (
                type(qp) is _DEFAULT_QUERY_PARAMS
                and "get" not in qp.__dict__
                and "__getitem__" not in qp.__dict__
            )
        if (
            QueryParams is _DEFAULT_QUERY_PARAMS
            and _DEFAULT_QUERY_PARAMS.__init__ is _DEFAULT_QUERY_PARAMS_INIT
        ):
            try:
                if (
                    _STARLETTE_REQ_QP_NS["QueryParams"] is _DEFAULT_QUERY_PARAMS
                    and _STARLETTE_DS_NS["parse_qsl"] is _DEFAULT_PARSE_QSL
                    and type(request.scope) is dict
                ):
                    qs = request.scope["query_string"]
                    return type(qs) is bytes and b"%" not in qs
            except KeyError:
                pass
    return False


def _get_query_param_value_fast(request: HTTPConnection, name: str) -> str | None:
    qp = _get_query_params_fast(request)
    if (
        _CAN_FAST_QUERY_PARAMS
        and type(qp) is _DEFAULT_QUERY_PARAMS
        and _DEFAULT_QUERY_PARAMS.get is _DEFAULT_QUERY_PARAMS_GET
        and _DEFAULT_QUERY_PARAMS.__getitem__ is _DEFAULT_QUERY_PARAMS_GETITEM
        and "get" not in qp.__dict__
        and "__getitem__" not in qp.__dict__
    ):
        return qp._dict.get(name)
    return qp.get(name)


def get_authorization_scheme_param(
    authorization_header_value: str | None,
) -> tuple[str, str]:
    if not authorization_header_value:
        return "", ""
    scheme, _, param = authorization_header_value.partition(" ")
    return scheme, param.strip()
