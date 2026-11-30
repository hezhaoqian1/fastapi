from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .api_key import APIKeyCookie as APIKeyCookie
    from .api_key import APIKeyHeader as APIKeyHeader
    from .api_key import APIKeyQuery as APIKeyQuery
    from .http import HTTPAuthorizationCredentials as HTTPAuthorizationCredentials
    from .http import HTTPBasic as HTTPBasic
    from .http import HTTPBasicCredentials as HTTPBasicCredentials
    from .http import HTTPBearer as HTTPBearer
    from .http import HTTPDigest as HTTPDigest
    from .oauth2 import OAuth2 as OAuth2
    from .oauth2 import OAuth2AuthorizationCodeBearer as OAuth2AuthorizationCodeBearer
    from .oauth2 import OAuth2PasswordBearer as OAuth2PasswordBearer
    from .oauth2 import OAuth2PasswordRequestForm as OAuth2PasswordRequestForm
    from .oauth2 import (
        OAuth2PasswordRequestFormStrict as OAuth2PasswordRequestFormStrict,
    )
    from .oauth2 import SecurityScopes as SecurityScopes
    from .open_id_connect_url import OpenIdConnect as OpenIdConnect

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "APIKeyCookie": ("fastapi.security.api_key", "APIKeyCookie"),
    "APIKeyHeader": ("fastapi.security.api_key", "APIKeyHeader"),
    "APIKeyQuery": ("fastapi.security.api_key", "APIKeyQuery"),
    "HTTPAuthorizationCredentials": (
        "fastapi.security.http",
        "HTTPAuthorizationCredentials",
    ),
    "HTTPBasic": ("fastapi.security.http", "HTTPBasic"),
    "HTTPBasicCredentials": ("fastapi.security.http", "HTTPBasicCredentials"),
    "HTTPBearer": ("fastapi.security.http", "HTTPBearer"),
    "HTTPDigest": ("fastapi.security.http", "HTTPDigest"),
    "OAuth2": ("fastapi.security.oauth2", "OAuth2"),
    "OAuth2AuthorizationCodeBearer": (
        "fastapi.security.oauth2",
        "OAuth2AuthorizationCodeBearer",
    ),
    "OAuth2PasswordBearer": ("fastapi.security.oauth2", "OAuth2PasswordBearer"),
    "OAuth2PasswordRequestForm": (
        "fastapi.security.oauth2",
        "OAuth2PasswordRequestForm",
    ),
    "OAuth2PasswordRequestFormStrict": (
        "fastapi.security.oauth2",
        "OAuth2PasswordRequestFormStrict",
    ),
    "SecurityScopes": ("fastapi.security._scopes", "SecurityScopes"),
    "OpenIdConnect": ("fastapi.security.open_id_connect_url", "OpenIdConnect"),
}

_LAZY_SUBMODULES: frozenset[str] = frozenset(
    {"api_key", "http", "oauth2", "open_id_connect_url"}
)

__all__ = list(_LAZY_EXPORTS)


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is not None:
        import importlib

        mod_name, attr_name = target
        val = getattr(importlib.import_module(mod_name), attr_name)
        return globals().setdefault(name, val)
    if name in _LAZY_SUBMODULES:
        import importlib

        mod = importlib.import_module(f"fastapi.security.{name}")
        return globals().setdefault(name, mod)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_LAZY_EXPORTS) | _LAZY_SUBMODULES)
