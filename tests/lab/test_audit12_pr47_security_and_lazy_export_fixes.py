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
# 1. [12B-F1] typing.get_type_hints() on SecurityBase & all 12 subclasses
#             + SecurityBaseModel lazy export without eager import
# ---------------------------------------------------------------------------


def test_audit12_security_base_type_hints_and_model_export() -> None:
    res = _run_fresh(
        """
import json, sys, typing
import fastapi
from fastapi.security.base import SecurityBase

pre_sec_models = "fastapi.openapi._security_models" in sys.modules
pre_oai_models = "fastapi.openapi.models" in sys.modules

base_hints = typing.get_type_hints(SecurityBase)

from fastapi.security.api_key import APIKeyBase, APIKeyCookie, APIKeyHeader, APIKeyQuery
from fastapi.security.http import HTTPBase, HTTPBasic, HTTPBearer, HTTPDigest
from fastapi.security.oauth2 import (
    OAuth2,
    OAuth2AuthorizationCodeBearer,
    OAuth2PasswordBearer,
)
from fastapi.security.open_id_connect_url import OpenIdConnect

all_classes = [
    SecurityBase,
    APIKeyBase,
    APIKeyQuery,
    APIKeyHeader,
    APIKeyCookie,
    HTTPBase,
    HTTPBasic,
    HTTPBearer,
    HTTPDigest,
    OAuth2,
    OAuth2PasswordBearer,
    OAuth2AuthorizationCodeBearer,
    OpenIdConnect,
]
hints_ok = {}
for cls in all_classes:
    h = typing.get_type_hints(cls)
    hints_ok[cls.__name__] = "scheme_name" in h

from fastapi.security.base import SecurityBaseModel
from fastapi.openapi._security_models import SecurityBase as OpenAPISecurityBase

print(json.dumps({
    "pre_sec_models": pre_sec_models,
    "pre_oai_models": pre_oai_models,
    "base_has_scheme_name": "scheme_name" in base_hints,
    "hints_ok": hints_ok,
    "same_model": SecurityBaseModel is OpenAPISecurityBase,
}))
"""
    )
    assert res["pre_sec_models"] is False
    assert res["pre_oai_models"] is False
    assert res["base_has_scheme_name"] is True
    hints_ok = res["hints_ok"]
    assert isinstance(hints_ok, dict)
    assert all(hints_ok.values())
    assert len(hints_ok) == 13
    assert res["same_model"] is True


# ---------------------------------------------------------------------------
# 2. [12B-F2] Pre-load security class / helper patch never poisons fast map
# ---------------------------------------------------------------------------


def test_audit12_preload_security_class_and_helper_patch_isolation() -> None:
    # (a) Unhashable patch on HTTPBearer must not crash unrelated APIKeyHeader route
    res_a = _run_fresh(
        """
import json
from dataclasses import dataclass
from typing import Annotated
from unittest.mock import patch
from fastapi import Depends, FastAPI
from fastapi.security import APIKeyHeader
import fastapi.security.http as sh
from fastapi.testclient import TestClient

@dataclass
class UnhashableFake:
    x: int = 1

app = FastAPI()
scheme = APIKeyHeader(name="X-Key")
with patch.object(sh, "HTTPBearer", UnhashableFake()):
    @app.get("/t")
    async def ep(v: Annotated[str, Depends(scheme)]):
        return {"v": v}
    r = TestClient(app).get("/t", headers={"X-Key": "real"})
print(json.dumps({"status": r.status_code, "body": r.json()}))
"""
    )
    assert res_a["status"] == 200
    assert res_a["body"] == {"v": "real"}

    # (b) Temporary MagicMock on HTTPBearer must not poison _FAST_SECURITY_CLASS_MAP
    res_b = _run_fresh(
        """
import json
from typing import Annotated
from unittest.mock import MagicMock, patch
from fastapi import Depends, FastAPI
from fastapi.security import APIKeyHeader
import fastapi.dependencies.utils as du
import fastapi.security.http as sh
from fastapi.testclient import TestClient

real_bearer = sh.HTTPBearer
fake = MagicMock()
app = FastAPI()
scheme = APIKeyHeader(name="X-Key")
with patch.object(sh, "HTTPBearer", fake):
    @app.get("/t")
    async def ep(v: Annotated[str, Depends(scheme)]):
        return {"v": v}
    r = TestClient(app).get("/t", headers={"X-Key": "real"})
print(json.dumps({
    "status": r.status_code,
    "has_real": real_bearer in du._FAST_SECURITY_CLASS_MAP,
    "has_fake": fake in du._FAST_SECURITY_CLASS_MAP,
}))
"""
    )
    assert res_b["status"] == 200
    assert res_b["has_real"] is True
    assert res_b["has_fake"] is False

    # (c) Temporary _get_api_key_header_value patch must not stick permanently
    res_c = _run_fresh(
        """
import json
from typing import Annotated
from unittest.mock import patch
from fastapi import Depends, FastAPI
import fastapi.dependencies.utils as du
import fastapi.security.api_key as sak
from fastapi.testclient import TestClient

real_fn = sak._get_api_key_header_value
fake_fn = lambda s, r: "TEMP_PATCHED"
app = FastAPI()
scheme = sak.APIKeyHeader(name="X-Key")
with patch.object(sak, "_get_api_key_header_value", fake_fn):
    @app.get("/t")
    async def ep(v: Annotated[str, Depends(scheme)]):
        return {"v": v}
    r = TestClient(app).get("/t", headers={"X-Key": "real"})
print(json.dumps({
    "status": r.status_code,
    "same_real_fn": du._GET_API_KEY_HEADER_VALUE is real_fn,
}))
"""
    )
    assert res_c["status"] == 200
    assert res_c["same_real_fn"] is True


# ---------------------------------------------------------------------------
# 3. [12B-F3] Direct submodule attribute traversal on fastapi.security
# ---------------------------------------------------------------------------


def test_audit12_security_package_lazy_submodule_attribute_access() -> None:
    res = _run_fresh(
        """
import json, types
import fastapi.security as fsec

all_before = list(fsec.__all__)
mods = {
    "oauth2": isinstance(fsec.oauth2, types.ModuleType),
    "http": isinstance(fsec.http, types.ModuleType),
    "api_key": isinstance(fsec.api_key, types.ModuleType),
    "open_id_connect_url": isinstance(fsec.open_id_connect_url, types.ModuleType),
}
print(json.dumps({
    "all_count": len(all_before),
    "no_submod_in_all": all(m not in all_before for m in mods),
    "mods": mods,
}))
"""
    )
    assert res["all_count"] == 15
    assert res["no_submod_in_all"] is True
    assert res["mods"] == {
        "oauth2": True,
        "http": True,
        "api_key": True,
        "open_id_connect_url": True,
    }


# ---------------------------------------------------------------------------
# 4. [12B-F4] PEP 562 __getattr__ never clobbers concurrent monkeypatch
# ---------------------------------------------------------------------------


def test_audit12_pep562_getattr_concurrent_monkeypatch_no_clobber() -> None:
    res = _run_fresh(
        """
import builtins, importlib, json, threading
import fastapi.applications as fapps
import fastapi.security as fsec
import fastapi.security.base as fsec_base

orig_import = builtins.__import__
orig_import_module = importlib.import_module

def _test_builtin_import_race(target_mod, attr_name, watched_mod, custom_val):
    started = threading.Event()
    proceed = threading.Event()

    def slow_import(name, *args, **kwargs):
        if name == watched_mod and not started.is_set():
            started.set()
            proceed.wait(timeout=5)
        return orig_import(name, *args, **kwargs)

    builtins.__import__ = slow_import
    try:
        t = threading.Thread(target=lambda: getattr(target_mod, attr_name))
        t.start()
        assert started.wait(timeout=5)
        setattr(target_mod, attr_name, custom_val)
        proceed.set()
        t.join(timeout=5)
        return getattr(target_mod, attr_name) is custom_val
    finally:
        builtins.__import__ = orig_import

def _test_importlib_race(target_mod, attr_name, watched_mod, custom_val):
    started = threading.Event()
    proceed = threading.Event()

    def slow_import_module(name, *args, **kwargs):
        if name == watched_mod and not started.is_set():
            started.set()
            proceed.wait(timeout=5)
        return orig_import_module(name, *args, **kwargs)

    importlib.import_module = slow_import_module
    try:
        t = threading.Thread(target=lambda: getattr(target_mod, attr_name))
        t.start()
        assert started.wait(timeout=5)
        setattr(target_mod, attr_name, custom_val)
        proceed.set()
        t.join(timeout=5)
        return getattr(target_mod, attr_name) is custom_val
    finally:
        importlib.import_module = orig_import_module

custom_sec_model = object()
custom_bearer = object()
custom_openapi = object()

base_ok = _test_builtin_import_race(
    fsec_base, "SecurityBaseModel", "fastapi.openapi._security_models", custom_sec_model
)
sec_ok = _test_importlib_race(
    fsec, "HTTPBearer", "fastapi.security.http", custom_bearer
)
apps_ok = _test_builtin_import_race(
    fapps, "get_openapi", "fastapi.openapi.utils", custom_openapi
)

print(json.dumps({"apps_ok": apps_ok, "sec_ok": sec_ok, "base_ok": base_ok}))
"""
    )
    assert res["apps_ok"] is True
    assert res["sec_ok"] is True
    assert res["base_ok"] is True
