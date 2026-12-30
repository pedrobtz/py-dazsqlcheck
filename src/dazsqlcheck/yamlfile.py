"""Read and write YAML so that a change to one part leaves the rest of the text alone."""

import difflib
import io
import re
from typing import Any

from ruamel.yaml import YAML
from ruamel.yaml.error import YAMLError

from dazsqlcheck.errors import ContractError

# Comments and blank lines up to a `---` line. ruamel.yaml drops them.
_PROLOGUE = re.compile(r"\A(?:[ \t]*(?:#[^\n]*)?\n)*---[ \t]*(?:#[^\n]*)?\n")
# (mapping, sequence, offset), the usual style first.
_STYLES = [(2, 4, 2), (2, 2, 0), (4, 4, 0), (4, 4, 2), (4, 6, 4), (4, 8, 4)]

_SAMPLE = 200  # lines


class YamlText:
    """A YAML document that is edited in place."""

    def __init__(self, text: str = "") -> None:
        found = _PROLOGUE.match(text)
        self._prologue = found.group() if found else ""
        body = text[len(self._prologue) :]
        try:
            self.data: Any = _yaml(_STYLES[0]).load(body)
            self._style = _style_of(body) if body else _STYLES[0]
        except YAMLError as error:
            raise ContractError(f"not valid YAML: {error}") from error

    def text(self) -> str:
        """Return the document as text, in the indentation it was read in."""
        return self._prologue + _dump(self.data, self._style)


def _yaml(style: tuple[int, int, int]) -> YAML:
    yaml = YAML()
    yaml.preserve_quotes = True
    yaml.width = 1_000_000  # never fold a long line
    mapping, sequence, offset = style
    yaml.indent(mapping=mapping, sequence=sequence, offset=offset)
    return yaml


def _dump(data: Any, style: tuple[int, int, int]) -> str:
    out = io.StringIO()
    _yaml(style).dump(data, out)
    return out.getvalue()


def _style_of(body: str) -> tuple[int, int, int]:
    """Find the indentation that writes the document back most like it was.

    The first tables stand for all of a long contract: writing takes seconds for thousands
    of lines, and this writes once for each style.
    """
    lines = body.splitlines()
    # The tables are where the lists are, whatever stands before them.
    start = next((i for i, line in enumerate(lines) if line.startswith("schema:")), 0)
    lines = lines[start : start + _SAMPLE]
    try:
        data = _yaml(_STYLES[0]).load("\n".join(lines) + "\n")
    except YAMLError:  # cut in the middle of a value
        lines = body.splitlines()
        data = _yaml(_STYLES[0]).load(body)
    best, fewest = _STYLES[0], len(lines) * 2 + 1
    for style in _STYLES:
        written = _dump(data, style).splitlines()
        if written == lines:
            return style
        changed = sum(line[0] in "+-" for line in difflib.unified_diff(lines, written, n=0))
        if changed < fewest:
            best, fewest = style, changed
    return best
