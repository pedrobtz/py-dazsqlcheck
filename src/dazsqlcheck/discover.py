"""Find the functions to check, and the comments that allow a finding, without running code."""

import ast
import io
import re
import tokenize
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from dazsqlcheck.errors import DazsqlcheckError

_COMMENT = re.compile(r"#\s*dazsqlcheck:\s*allow\[\s*([\w-]+)\s*\]\s*(.*)")
_SKIPPED = ("__pycache__", "node_modules", "site-packages")


@dataclass(frozen=True)
class Parameter:
    """A parameter, as far as the source tells."""

    name: str
    frame: bool  # annotated as a DataFrame
    session: bool
    tag: str | None  # the table in Annotated[DataFrame, "table:orders"]
    default: bool


@dataclass(frozen=True)
class Source:
    """A function at the top of a module."""

    name: str
    line: int
    end: int
    parameters: tuple[Parameter, ...]
    candidate: bool  # whether it takes or returns a DataFrame, or takes a session


@dataclass(frozen=True)
class Comment:
    """``# dazsqlcheck: allow[rule] reason``, and the line of code that it is about."""

    line: int
    about: int
    rule: str
    reason: str


def scan(path: Path) -> list[Source]:
    """The functions at the top of a file."""
    try:
        tree = ast.parse(path.read_bytes(), str(path))
    except (SyntaxError, ValueError) as error:
        raise DazsqlcheckError(f"cannot read {path}: {error}") from error
    names = _imports(tree)
    found = []
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef):
            continue
        parameters = tuple(_parameters(node.args, names))
        returned, _ = _annotation(node.returns, names)
        candidate = "DataFrame" in returned or any(p.frame or p.session for p in parameters)
        found.append(
            Source(node.name, node.lineno, node.end_lineno or node.lineno, parameters, candidate)
        )
    return found


def files(given: Path) -> Iterator[Path]:
    """A Python file, or those of a folder. Hidden folders and environments are left out."""
    if given.is_file():
        yield given
        return
    if not given.is_dir():
        raise DazsqlcheckError(f"there is no file or folder {given}")
    for path in sorted(given.rglob("*.py")):
        folders = path.relative_to(given).parts[:-1]
        if not any(name.startswith(".") or name in _SKIPPED for name in folders):
            yield path


def module_of(path: Path, given: Path) -> tuple[Path, str]:
    """The folder from which Python can import a file, and its name there.

    That is the folder above its packages. Folders without ``__init__.py`` between it and the
    folder that was given are taken for packages too, but not ``src``.
    """
    root = path.parent
    while (root / "__init__.py").is_file():
        root = root.parent
    if given.is_dir() and given in root.parents:
        between = root.relative_to(given).parts
        root = given / "src" if between[0] == "src" else given
    parts = path.relative_to(root).with_suffix("").parts
    return root, ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def comments(path: Path) -> list[Comment]:
    """The comments of a file that allow a finding. One on a line of its own is about the next."""
    text = path.read_bytes()
    if b"dazsqlcheck:" not in text:
        return []
    found: list[Comment] = []
    waiting: list[tuple[int, str, str]] = []
    code = -1  # the last line with code on it
    skipped = (tokenize.NL, tokenize.NEWLINE, tokenize.INDENT, tokenize.DEDENT, tokenize.ENCODING)
    try:
        for token in tokenize.tokenize(io.BytesIO(text).readline):
            line = token.start[0]
            if token.type == tokenize.COMMENT:
                if match := _COMMENT.match(token.string):
                    rule, reason = match[1], match[2].strip()
                    if line == code:
                        found.append(Comment(line, line, rule, reason))
                    else:
                        waiting.append((line, rule, reason))
            elif token.type not in skipped:
                found += [Comment(at, line, rule, reason) for at, rule, reason in waiting]
                waiting, code = [], token.end[0]
    except (tokenize.TokenError, SyntaxError):
        pass  # it was imported, so this is another file by now
    return found


def _imports(tree: ast.Module) -> dict[str, str]:
    """Full names, by the names that the module gives them."""
    names: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names |= {alias.asname: alias.name for alias in node.names if alias.asname}
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            for alias in node.names:
                names[alias.asname or alias.name] = f"{node.module}.{alias.name}"
    return names


def _parameters(given: ast.arguments, names: dict[str, str]) -> Iterator[Parameter]:
    plain = [*given.posonlyargs, *given.args]
    optional = len(plain) - len(given.defaults)
    for number, one in enumerate(plain):
        yield _parameter(one, number >= optional, names)
    for one, default in zip(given.kwonlyargs, given.kw_defaults, strict=True):
        yield _parameter(one, default is not None, names)


def _parameter(given: ast.arg, default: bool, names: dict[str, str]) -> Parameter:
    kinds, tag = _annotation(given.annotation, names)
    session = "SparkSession" in kinds or (given.arg == "spark" and given.annotation is None)
    return Parameter(given.arg, "DataFrame" in kinds, session, tag, default)


def _annotation(node: ast.expr | None, names: dict[str, str]) -> tuple[set[str], str | None]:
    """Which of PySpark's classes an annotation names, and the table that its tag names."""
    kinds: set[str] = set()
    tag = None
    waiting: list[ast.AST] = [node] if node else []
    while waiting:
        part = waiting.pop()
        if isinstance(part, ast.Name | ast.Attribute):
            full = _full_name(part, names)
            package, _, last = full.rpartition(".")
            if package.startswith("pyspark.sql") and last in ("DataFrame", "SparkSession"):
                kinds.add(last)
        elif isinstance(part, ast.Constant) and isinstance(part.value, str):
            if part.value.startswith("table:"):
                tag = part.value[6:].strip()
                continue
            try:
                waiting.append(ast.parse(part.value, mode="eval").body)
            except SyntaxError:
                continue  # another tag
        else:
            waiting += ast.iter_child_nodes(part)
    return kinds, tag


def _full_name(node: ast.AST, names: dict[str, str]) -> str:
    if isinstance(node, ast.Attribute):
        return f"{_full_name(node.value, names)}.{node.attr}"
    return names.get(node.id, node.id) if isinstance(node, ast.Name) else ""
