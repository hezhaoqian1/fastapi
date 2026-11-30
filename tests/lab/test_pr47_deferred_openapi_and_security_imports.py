import json
import os
import subprocess
import sys

PY = sys.executable


def _run_fresh(code: str) -> dict[str, object]:
    env = dict(os.environ)
    env["PYDANTIC_DISABLE_PLUGINS"] = "__all__"
    cp = subprocess.run(
        [PY, "-c", code],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(cp.stdout.strip().splitlines()[-1])


# ---------------------------------------------------------------------------
# 1. Bare `import fastapi` must NOT eagerly import heavy OpenAPI or security modules
# ---------------------------------------------------------------------------


def test_pr47_import_fastapi_defers_heavy_openapi_and_security_modules() -> None:
    res = _run_fresh(
        """
import json, sys, typing
import fastapi

checked = [
    "fastapi.openapi.models",
    "fastapi.openapi.utils",
    "fastapi.openapi.docs",
    "email_validator",
    "fastapi.security.oauth2",
    "fastapi.security.http",
    "fastapi.security.api_key",
    "fastapi.security.open_id_connect_url",
]
loaded = {m: (m in sys.modules) for m in checked}
# Ensure typing.get_type_hints(fastapi.Query) AND TypeAdapter(fastapi.params.Example)
# work BEFORE fastapi.openapi.models is loaded
import fastapi.applications as fapps
import fastapi.params as fparams
import fastapi.security as fsec
from pydantic import TypeAdapter

hints = typing.get_type_hints(fastapi.Query)
has_examples_hint = "openapi_examples" in hints
example_hints = typing.get_type_hints(fparams.Example)
example_val = TypeAdapter(fparams.Example).validate_python(
    {"summary": "pre", "externalValue": "https://example.com/pre", "x-pre": 7}
)
apps_dir = dir(fapps)
sec_dir = dir(fsec)
loaded_after_hints = "fastapi.openapi.models" in sys.modules
print(json.dumps({
    "loaded": loaded,
    "has_examples_hint": has_examples_hint,
    "has_external_value_hint": "externalValue" in example_hints,
    "example_x_pre": example_val["x-pre"],
    "apps_dir_has_lazy": all(
        n in apps_dir
        for n in (
            "get_openapi",
            "get_redoc_html",
            "get_swagger_ui_html",
            "get_swagger_ui_oauth2_redirect_html",
        )
    ),
    "sec_dir_has_lazy": all(
        n in sec_dir
        for n in ("OAuth2PasswordBearer", "HTTPBearer", "APIKeyHeader", "SecurityScopes")
    ),
    "loaded_after_hints": loaded_after_hints,
}))
"""
    )
    loaded = res["loaded"]
    assert isinstance(loaded, dict)
    for mod, is_loaded in loaded.items():
        assert is_loaded is False, (
            f"Module {mod!r} was eagerly imported by `import fastapi`"
        )
    assert res["has_examples_hint"] is True
    assert res["has_external_value_hint"] is True
    assert res["example_x_pre"] == 7
    assert res["apps_dir_has_lazy"] is True
    assert res["sec_dir_has_lazy"] is True
    assert res["loaded_after_hints"] is False


# ---------------------------------------------------------------------------
# 2. Using security schemes & serving requests defers full fastapi.openapi.models
# ---------------------------------------------------------------------------


def test_pr47_security_and_route_registration_defer_full_openapi_models() -> None:
    res = _run_fresh(
        """
import json, sys
from typing import Annotated
from fastapi import Depends, FastAPI, Security
from fastapi.security import (
    APIKeyHeader,
    HTTPAuthorizationCredentials,
    HTTPBearer,
    OAuth2PasswordBearer,
    OpenIdConnect,
    SecurityScopes,
)
from fastapi.testclient import TestClient

oauth2 = OAuth2PasswordBearer(tokenUrl="/token", scopes={"read": "Read"})
api_key = APIKeyHeader(name="X-API-Key")
bearer = HTTPBearer()
oidc = OpenIdConnect(openIdConnectUrl="https://example.com/.well-known")

app = FastAPI()

def get_scoped(
    scopes: SecurityScopes,
    token: Annotated[str, Depends(oauth2)],
) -> dict[str, object]:
    return {"token": token, "scopes": scopes.scopes}

@app.get("/secure")
async def secure_ep(
    info: Annotated[dict[str, object], Security(get_scoped, scopes=["read"])],
    key: Annotated[str, Depends(api_key)],
    cred: Annotated[HTTPAuthorizationCredentials, Depends(bearer)],
) -> dict[str, object]:
    return {"info": info, "key": key, "cred": cred.credentials}

client = TestClient(app)
r = client.get(
    "/secure",
    headers={"Authorization": "Bearer tok123", "X-API-Key": "k99"},
)
assert r.status_code == 200
body = r.json()

pre_openapi = {
    m: (m in sys.modules)
    for m in (
        "fastapi.openapi.models",
        "fastapi.openapi.utils",
        "fastapi.openapi.docs",
        "email_validator",
    )
}

schema = app.openapi()
docs_r = client.get("/docs")
redoc_r = client.get("/redoc")
redir_r = client.get("/docs/oauth2-redirect")

import fastapi.openapi.models as oai_models
import fastapi.params as fparams
from pydantic import TypeAdapter

example_ok = TypeAdapter(oai_models.Example).validate_python(
    {"summary": "s", "externalValue": "https://example.com/ex", "x-ext": 1}
)

print(json.dumps({
    "body": body,
    "pre_openapi": pre_openapi,
    "schemes": sorted(schema["components"]["securitySchemes"].keys()),
    "docs_status": docs_r.status_code,
    "redoc_status": redoc_r.status_code,
    "redir_status": redir_r.status_code,
    "same_example": oai_models.Example is fparams.Example,
    "oauth2_model_isinstance": isinstance(oauth2.model, oai_models.OAuth2),
    "apikey_model_isinstance": isinstance(api_key.model, oai_models.APIKey),
    "bearer_model_isinstance": isinstance(bearer.model, oai_models.HTTPBearer),
    "oidc_model_isinstance": isinstance(oidc.model, oai_models.OpenIdConnect),
    "example_x_ext": example_ok["x-ext"],
}))
"""
    )
    assert res["body"] == {
        "info": {"token": "tok123", "scopes": ["read"]},
        "key": "k99",
        "cred": "tok123",
    }
    pre = res["pre_openapi"]
    assert isinstance(pre, dict)
    for mod, is_loaded in pre.items():
        assert is_loaded is False, f"Module {mod!r} loaded before OpenAPI/docs access"
    assert res["schemes"] == ["APIKeyHeader", "HTTPBearer", "OAuth2PasswordBearer"]
    assert res["docs_status"] == 200
    assert res["redoc_status"] == 200
    assert res["redir_status"] == 200
    assert res["same_example"] is True
    assert res["oauth2_model_isinstance"] is True
    assert res["apikey_model_isinstance"] is True
    assert res["bearer_model_isinstance"] is True
    assert res["oidc_model_isinstance"] is True
    assert res["example_x_ext"] == 1


# ---------------------------------------------------------------------------
# 3. Lazy exports on fastapi.applications & pre-load security monkeypatch parity
# ---------------------------------------------------------------------------


def test_pr47_applications_lazy_exports_and_preload_monkeypatch_parity() -> None:
    res = _run_fresh(
        """
import json, sys
from typing import Annotated
import fastapi.applications as fapps
from fastapi import Depends, FastAPI, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.testclient import TestClient

# 1) Monkeypatch fastapi.applications.get_openapi BEFORE first app.openapi()
called_custom_openapi = 0
def _custom_openapi(**kwargs):
    global called_custom_openapi
    called_custom_openapi += 1
    return {"openapi": "3.1.0", "info": {"title": "custom", "version": "1"}, "paths": {}}

orig_present_before = "get_openapi" in fapps.__dict__
fapps.get_openapi = _custom_openapi
app = FastAPI()
schema = app.openapi()
del fapps.get_openapi

# 1b) unittest.mock.patch on fastapi.applications.get_openapi works cleanly
from unittest.mock import patch

app_patch = FastAPI()
with patch(
    "fastapi.applications.get_openapi",
    return_value={"openapi": "3.1.0", "info": {"title": "patched", "version": "1"}, "paths": {}},
) as mock_get_openapi:
    patched_schema = app_patch.openapi()
mock_patch_called = mock_get_openapi.call_count

# 2) Importing lazy exports directly from fastapi.applications works
from fastapi.applications import (
    get_openapi,
    get_redoc_html,
    get_swagger_ui_html,
    get_swagger_ui_oauth2_redirect_html,
)

# 3) Monkeypatching HTTPBearer.__call__ BEFORE first request (before lazy fast-sec init!)
bearer = HTTPBearer()
orig_call = HTTPBearer.__call__
patched_calls = 0

async def _patched_bearer_call(self, request: Request):
    global patched_calls
    patched_calls += 1
    return HTTPAuthorizationCredentials(scheme="Bearer", credentials="PATCHED")

HTTPBearer.__call__ = _patched_bearer_call
app2 = FastAPI()

@app2.get("/b")
async def ep_b(cred: Annotated[HTTPAuthorizationCredentials, Depends(bearer)]):
    return {"c": cred.credentials}

try:
    r = TestClient(app2).get("/b", headers={"Authorization": "Bearer REAL"})
    assert r.status_code == 200
    body = r.json()
finally:
    HTTPBearer.__call__ = orig_call

print(json.dumps({
    "orig_present_before": orig_present_before,
    "called_custom_openapi": called_custom_openapi,
    "custom_title": schema["info"]["title"],
    "mock_patch_called": mock_patch_called,
    "patched_title": patched_schema["info"]["title"],
    "exports_callable": all(callable(x) for x in (
        get_openapi, get_redoc_html, get_swagger_ui_html, get_swagger_ui_oauth2_redirect_html
    )),
    "patched_calls": patched_calls,
    "body": body,
}))
"""
    )
    assert res["orig_present_before"] is False
    assert res["called_custom_openapi"] == 1
    assert res["custom_title"] == "custom"
    assert res["mock_patch_called"] == 1
    assert res["patched_title"] == "patched"
    assert res["exports_callable"] is True
    assert res["patched_calls"] == 1
    assert res["body"] == {"c": "PATCHED"}
