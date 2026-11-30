from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from fastapi.openapi._security_models import SecurityBase as SecurityBaseModel


class SecurityBase:
    if TYPE_CHECKING:
        model: SecurityBaseModel
    scheme_name: str


def __getattr__(name: str) -> Any:
    if name == "SecurityBaseModel":
        from fastapi.openapi._security_models import SecurityBase as _val

        return globals().setdefault("SecurityBaseModel", _val)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals()) | {"SecurityBaseModel"})
