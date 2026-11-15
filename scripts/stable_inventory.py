"""The Python SDK's stable surface, read from the installed package (scripts/stable-inventory.mjs runs
this with the SDK's interpreter and writes what it prints to docs/stable/python.md).

Every public module's exported names (``__all__``, or every name without a leading underscore that
the module itself defines when it has none), each with its kind and signature from ``inspect``; each
public class's members, its own and those it inherits from Ripresa's classes; ``python -m ripresa``'s
commands and flags, read from its argparse parsers; the pytest plugin's fixtures and ini options; and
the environment variables the package reads. Lines starting ``problem:`` are inconsistencies the
generator reports and fails on.
"""

from __future__ import annotations

import argparse
import dataclasses
import enum
import importlib
import inspect
import pathlib
import re
import sys
import typing
from typing import Any

MODULES = [
    "ripresa",
    "ripresa.encryption",
    "ripresa.testing",
    "ripresa.testing.pytest",
    "ripresa.adapters.sqlalchemy",
    "ripresa.adapters.django",
]

# Exported, documented as experimental (docs/versioning.md, "What 1.0 declares stable"): listed with
# their kind marked, so a change shows, but a minor release may change them.
EXPERIMENTAL = {
    "ripresa.testing": {
        "arm", "arm_from_env", "disarm", "fired", "release", "fault_boundary", "Armed", "FAULT_POINTS", "KILL_STATUS",
    },
}  # fmt: skip

out: list[str] = []
problems: list[str] = []


def clean(text: str) -> str:
    """No addresses: a default's repr is the same in every run. Forward references as their text."""
    text = re.sub(r" at 0x[0-9a-f]+", "", text)
    return re.sub(r"ForwardRef\('([^']*)'(?:, module='[^']*')?\)", r"\1", text)


def fixture(obj: Any) -> bool:
    return type(obj).__name__ == "FixtureFunctionDefinition" or hasattr(obj, "_pytestfixturefunction")


def sig(obj: Any) -> str:
    try:
        return clean(str(inspect.signature(obj)))
    except (TypeError, ValueError):
        return "(...)"


def cell(text: str) -> str:
    return text.replace("|", "\\|").replace("\n", " ")


def code(text: str) -> str:
    return f"`{text}`" if text else ""


def ours(obj: Any) -> bool:
    return (getattr(obj, "__module__", None) or "").split(".")[0] == "ripresa"


def kind_of(obj: Any) -> str:
    if inspect.isclass(obj):
        if issubclass(obj, BaseException):
            return "exception"
        if issubclass(obj, enum.Enum):
            return "enum"
        if dataclasses.is_dataclass(obj):
            return "dataclass"
        if typing.is_typeddict(obj):
            return "TypedDict"
        if getattr(obj, "_is_protocol", False):
            return "protocol"
        if issubclass(obj, tuple) and hasattr(obj, "_fields"):
            return "named tuple"
        return "class"
    if inspect.iscoroutinefunction(obj):
        return "async function"
    if inspect.isfunction(obj) or inspect.isbuiltin(obj):
        return "function"
    if typing.get_origin(obj) is not None or type(obj).__name__ in ("_LiteralGenericAlias", "_UnionGenericAlias", "UnionType"):
        return "type alias"
    if isinstance(obj, (int, float, str, frozenset, tuple)):
        return "constant"
    return type(obj).__name__


def describe(name: str, obj: Any) -> str:
    k = kind_of(obj)
    if k in ("function", "async function"):
        return code(sig(obj))
    if k == "type alias":
        return code(clean(repr(obj)).replace("typing.", ""))
    if k == "constant":
        return "" if name == "__version__" else code(repr(sorted(obj) if isinstance(obj, frozenset) else obj))
    if inspect.isclass(obj):
        bases = [b.__qualname__ for b in obj.__bases__ if b is not object]
        head = f"({', '.join(bases)})" if bases else ""
        if k == "enum":
            return f"{head} " + ", ".join(code(f"{m.name}={m.value!r}") for m in obj)
        if k == "TypedDict" or (k == "exception" and "__init__" not in vars(obj)):
            return head
        return f"{head} {code(sig(obj))}".strip()
    return ""


def internal(value: Any) -> bool:
    """A member documented as the SDK's own: its docstring starts with "Internal" (versioning.md:
    not covered)."""
    target = value.fget if isinstance(value, property) else getattr(value, "__func__", value)
    return (inspect.getdoc(target) or "").startswith("Internal")


def members(cls: type) -> list[tuple[str, str, str]]:
    """A class's public members, own and inherited from Ripresa's classes: (name, kind, shape).
    Members documented as internal are ("name", "internal", "")."""
    rows: dict[str, tuple[str, str, str]] = {}
    fields = {f.name: f for f in dataclasses.fields(cls)} if dataclasses.is_dataclass(cls) else {}
    hints = {}
    for klass in reversed(cls.__mro__):
        if not ours(klass):
            continue
        hints.update(getattr(klass, "__annotations__", {}))
        for name, value in vars(klass).items():
            if name.startswith("_") and name not in ("__call__", "__aenter__", "__aexit__", "__enter__", "__exit__", "__aiter__", "__iter__"):
                continue
            if (isinstance(value, (property, staticmethod, classmethod)) or inspect.isfunction(value)) and internal(value):
                rows[name] = (name, "internal", "")
            elif isinstance(value, property):
                ann = value.fget.__annotations__.get("return", "") if value.fget else ""
                rows[name] = (name, "property", code(str(ann)))
            elif isinstance(value, (staticmethod, classmethod)):
                rows[name] = (name, type(value).__name__, code(sig(getattr(cls, name))))
            elif inspect.isfunction(value):
                rows[name] = (name, "async method" if inspect.iscoroutinefunction(value) else "method", code(sig(value)))
            elif name in fields or name in hints:
                pass  # a field, below
            elif isinstance(value, enum.Enum):
                pass
            elif inspect.isclass(value) or callable(value):
                rows[name] = (name, kind_of(value), "")
            else:
                rows[name] = (name, "attribute", code(clean(repr(value))) if isinstance(value, (int, str, float)) else "")
    for name, ann in hints.items():
        if name.startswith("_") or name in rows or typing.get_origin(ann) is typing.ClassVar or str(ann).startswith("ClassVar["):
            continue
        if fields and name not in fields:
            continue
        rows[name] = (name, "field", code(str(ann)))
    return sorted(rows.values())


def exported(mod: Any) -> tuple[list[str], bool]:
    names = getattr(mod, "__all__", None)
    if names is not None:
        return sorted(names, key=lambda n: (n.lower(), n)), True
    own = [
        n for n, v in vars(mod).items()
        if not n.startswith("_") and not inspect.ismodule(v) and not fixture(v) and n != "TYPE_CHECKING"
        and getattr(v, "__module__", mod.__name__) == mod.__name__
    ]  # fmt: skip
    return sorted(own), False


def module_section(modname: str) -> None:
    mod = importlib.import_module(modname)
    names, declared = exported(mod)
    out.append(f"## `{modname}`")
    out.append("")
    out.append(f"Exports {'`__all__`' if declared else 'every name it defines without a leading underscore (it has no `__all__`)'}: {len(names)} names.")
    out.append("")
    if declared:
        # Names a public module defines without a leading underscore and leaves out of __all__ look public.
        stray = sorted(
            n for n, v in vars(mod).items()
            if not n.startswith("_") and n not in names and not inspect.ismodule(v)
            and getattr(v, "__module__", None) == modname and (inspect.isclass(v) or inspect.isfunction(v))
        )  # fmt: skip
        for n in stray:
            problems.append(f"{modname}.{n} has no leading underscore but isn't in __all__")
    out.append("| Name | Kind | Signature |")
    out.append("|---|---|---|")
    classes: list[tuple[str, type]] = []
    for name in names:
        obj = getattr(mod, name)
        kind = kind_of(obj) + (", experimental" if name in EXPERIMENTAL.get(modname, set()) else "")
        out.append(f"| {code(name)} | {kind} | {cell(describe(name, obj))} |")
        if inspect.isclass(obj) and ours(obj):
            classes.append((name, obj))
    out.append("")
    for name, cls in classes:
        rows = members(cls)
        public = [r for r in rows if r[1] != "internal"]
        hidden = [r[0] for r in rows if r[1] == "internal"]
        if not rows:
            continue
        out.append(f"### `{modname}.{name}`")
        out.append("")
        if public:
            out.append("| Member | Kind | Signature or type |")
            out.append("|---|---|---|")
            for member, k, shape in public:
                out.append(f"| {code(member)} | {k} | {cell(shape)} |")
            out.append("")
        if hidden:
            out.append(f"Internal, not covered (documented so): {', '.join(code(h) for h in hidden)}.")
            out.append("")


class _Parsed(Exception):
    def __init__(self, parser: argparse.ArgumentParser) -> None:
        self.parser = parser


def parser_of(call: Any) -> argparse.ArgumentParser:
    """The parser a command line's main builds: the first parse_args call stops it."""
    original = argparse.ArgumentParser.parse_args

    def caught(self: argparse.ArgumentParser, *args: Any, **kwargs: Any) -> Any:
        raise _Parsed(self)

    argparse.ArgumentParser.parse_args = caught  # type: ignore[method-assign]
    try:
        call()
    except _Parsed as found:
        return found.parser
    finally:
        argparse.ArgumentParser.parse_args = original  # type: ignore[method-assign]
    raise RuntimeError("no parser")


def flag_rows(parser: argparse.ArgumentParser, prefix: str) -> list[str]:
    rows = []
    for action in parser._actions:  # noqa: SLF001 - argparse has no public reader
        if isinstance(action, (argparse._HelpAction, argparse._SubParsersAction)):  # noqa: SLF001
            continue
        name = ", ".join(action.option_strings) or f"<{action.dest}>"
        takes = "flag" if action.nargs == 0 else (getattr(action.type, "__name__", None) or "text")
        default = "" if action.default in (None, False, argparse.SUPPRESS) else repr(action.default)
        rows.append(f"| {code(prefix)} | {code(name)} | {takes} | {code(default)} |")
    return rows


def cli_section() -> None:
    main = importlib.import_module("ripresa.__main__")
    replay = importlib.import_module("ripresa._replay")
    out.append("## `python -m ripresa`")
    out.append("")
    out.append("| Command | Argument or flag | Takes | Default |")
    out.append("|---|---|---|---|")
    top = parser_of(lambda: main.main(["migrate"]))
    for action in top._actions:  # noqa: SLF001
        if isinstance(action, argparse._SubParsersAction):  # noqa: SLF001
            for command, sub in sorted(action.choices.items()):
                if command == "replay":
                    continue
                out.extend(flag_rows(sub, command))
    out.extend(flag_rows(parser_of(lambda: replay.main([])), "replay"))
    out.append("")


def pytest_section() -> None:
    plugin = importlib.import_module("ripresa.testing.pytest")
    ini: list[str] = []

    class Recorder:
        def addini(self, name: str, help: str, *args: Any, **kwargs: Any) -> None:  # noqa: A002
            ini.append(name)

        def addoption(self, *names: str, **kwargs: Any) -> None:
            ini.extend(names)

    plugin.pytest_addoption(Recorder())
    fixtures = sorted(n for n, v in vars(plugin).items() if not n.startswith("_") and fixture(v))
    out.append("## The pytest plugin (`-p ripresa.testing.pytest`)")
    out.append("")
    out.append(f"Fixtures: {', '.join(code(f) for f in fixtures)}.")
    out.append("")
    out.append(f"Ini options: {', '.join(code(i) for i in sorted(ini))}.")
    out.append("")


def environment_section() -> None:
    src = pathlib.Path(importlib.import_module("ripresa").__file__ or "").parent
    found: dict[str, set[str]] = {}
    for path in sorted(src.rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        for m in re.finditer(r"\b(RIPRESA_[A-Z0-9_]+)\b", text):
            found.setdefault(m.group(1), set()).add(str(path.relative_to(src.parent)))
    out.append("## Environment variables")
    out.append("")
    out.append("Every `RIPRESA_*` name the package's source mentions, and where.")
    out.append("")
    out.append("| Variable | Read in |")
    out.append("|---|---|")
    for name, files in sorted(found.items()):
        out.append(f"| {code(name)} | {', '.join(sorted(files))} |")
    out.append("")


def main() -> int:
    for modname in MODULES:
        module_section(modname)
    cli_section()
    pytest_section()
    environment_section()
    sys.stdout.write("\n".join(out))
    for p in problems:
        sys.stdout.write(f"\nproblem: {p}")
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
