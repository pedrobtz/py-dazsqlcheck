"""The process that traces one function. `check` starts it with `pyspark` not yet imported."""

import importlib
import importlib.util
import inspect
import pickle
import re
import sys
import traceback
import types
import typing
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from dazsqlcheck import layer, readers
from dazsqlcheck.checks import Function, Request, Result
from dazsqlcheck.layer import DataFrame, Recorder, Session, is_code, open_table, shorten
from dazsqlcheck.model import Column, Key, Table, find_table
from dazsqlcheck.outputs import differences, repeats
from dazsqlcheck.plan import Relation
from dazsqlcheck.report import ERROR, Finding


def main(question: str, answer: str) -> None:
    """Read a request from one file and write the result to another."""
    request: Request = pickle.loads(Path(question).read_bytes())
    Path(answer).write_bytes(pickle.dumps(trace(request)))


def trace(request: Request) -> Result:
    """Run the function and collect what was found."""
    recorder = Recorder(request.tables, request.relationships)
    result = Result(recorder.findings, [], recorder.proven)
    if request.explain:
        recorder.steps = result.steps
    try:
        session = layer.install(recorder)
        readers.install(request.readers, request.writers, recorder, session)
        recorder.targets = request.writes
        for table in (*request.writes.values(), *filter(None, [request.returns])):
            _table(recorder, table, "")
        function = _function(request.function)
        values = pickle.loads(request.arguments)
        arguments = _bind(function, request.bindings, values, recorder, session, result.bindings)
        if arguments is not None:
            returned = function(**arguments)
            _outputs(returned, recorder)
            for merge in recorder.waiting:
                with recorder.at(merge._place):
                    recorder.add(
                        "not-checked", ERROR, "a merge without execute() does nothing: not checked"
                    )
            for target in request.writes.keys() - recorder.written:
                _problem(recorder, "not-checked", f"writes: nothing was written to {target}")
            _check_result(returned, request, function, recorder)
            if request.infer and isinstance(returned, DataFrame):
                result.inferred = _as_table(
                    recorder.read(returned.expression, record=False), returned.columns
                )
            if not (recorder.outputs or recorder.joins or recorder.findings):
                message = "nothing to check: it returned no DataFrame, and it wrote and joined none"
                recorder.findings.append(Finding("not-checked", ERROR, message))
    except (Exception, SystemExit) as error:
        _explain(error, recorder)
    return result


def _problem(recorder: Recorder, rule: str, message: str) -> None:
    recorder.findings.append(Finding(rule, ERROR, message))


def _table(recorder: Recorder, name: str, what: str) -> Table | None:
    """A table of the contract, or a finding that there is none."""
    table = find_table(recorder.tables, name)
    if table is None:
        hint = layer.did_you_mean(name, [t.name for t in recorder.tables])
        _problem(recorder, "unknown-table", f"{what}no table {name} in the contract{hint}")
    return table


def _function(request: Function) -> Any:
    try:
        module = importlib.import_module(request.module)
    except ModuleNotFoundError as error:
        # pytest can import a test file that is on no path.
        if error.name != request.module.split(".")[0] and error.name != request.module:
            raise
        if request.file is None:
            raise
        spec = importlib.util.spec_from_file_location(request.module, request.file)
        if spec is None or spec.loader is None:
            raise
        module = importlib.util.module_from_spec(spec)
        sys.modules[request.module] = module
        spec.loader.exec_module(module)
    found: Any = module
    for name in request.name.split("."):
        found = getattr(found, name)
    return found


def _bind(
    function: Any,
    given: Mapping[str, str | Function],
    values: Mapping[str, Any],
    recorder: Recorder,
    session: Any,
    bindings: list[str],
) -> dict[str, Any] | None:
    """Give each parameter its table or value, or report why one has none."""
    parameters = inspect.signature(function).parameters
    before = len(recorder.findings)
    takes_any = any(p.kind is p.VAR_KEYWORD for p in parameters.values())
    for name in (*given, *values):
        if name not in parameters and not takes_any:
            message = f"{function.__qualname__} has no parameter {name}"
            _problem(recorder, "not-checked", message)
    arguments = {k: v for k, v in values.items() if k in parameters or takes_any}
    for name, parameter in parameters.items():
        if name in values or parameter.kind in (parameter.VAR_KEYWORD, parameter.VAR_POSITIONAL):
            continue
        kinds, tag = _annotation(parameter.annotation, function)
        by_name = any(kind is DataFrame for kind in kinds) and name in recorder.stored
        if name in given:
            table, how = given[name], "test"
        elif tag:
            table, how = tag, "annotation"
        elif by_name:
            table, how = name, "name"
        elif any(kind is Session for kind in kinds) or (name == "spark" and not kinds):
            arguments[name] = session
            continue
        elif parameter.default is not parameter.empty:
            continue
        else:
            _problem(
                recorder,
                "not-checked",
                f"parameter {name} has no table and no value. Give {name}='<table>' or "
                f"args={{'{name}': ...}}",
            )
            continue
        if isinstance(table, Function):
            arguments[name], how = _result_of(table, name, recorder, session)
        elif found := _table(recorder, table, f"{name}: "):
            arguments[name] = open_table(recorder, session, recorder.stored[found.name])
        bindings.append(f"{name} <- {table} ({how})")
    return arguments if len(recorder.findings) == before else None


def _result_of(
    given: Function, parameter: str, recorder: Recorder, session: Any
) -> tuple[Any, str]:
    """What another function returns: what it declares, or else what it does."""
    function = _function(given)
    declared = _tag(function, "table:")
    if declared:
        found = _table(recorder, declared, f"{given}: ")
        frame = open_table(recorder, session, recorder.stored[found.name]) if found else None
        return frame, f"declared as {declared}"
    # Its own check tells what is wrong with it. Here only a mistake that stops it counts.
    before = len(recorder.findings), len(recorder.proven), recorder.outputs, recorder.joins
    problem, result = "it returns no single DataFrame", None
    try:
        arguments = _bind(function, {}, {}, recorder, session, [])
        if arguments is None:
            problem = recorder.findings[before[0]].message
        else:
            result = function(**arguments)
    except (Exception, SystemExit) as error:
        _explain(error, recorder)
        problem = recorder.findings[-1].message
    del recorder.findings[before[0] :], recorder.proven[before[1] :]
    recorder.outputs, recorder.joins = before[2:]
    if not isinstance(result, DataFrame):
        _problem(recorder, "not-checked", f"{parameter}: cannot use {given}: {problem}")
    return result, "as it is now. Check that function too"


def _annotation(annotation: Any, function: Any) -> tuple[list[Any], str | None]:
    """The classes an annotation allows, and the table its tag names."""
    if isinstance(annotation, str):
        try:
            annotation = eval(annotation, getattr(function, "__globals__", {}))
        except Exception:  # a name imported for type checkers only
            return [annotation], None
        return _annotation(annotation, function)  # text inside text, or a class
    if annotation is inspect.Parameter.empty:
        return [], None
    if typing.get_origin(annotation) is typing.Annotated:
        inner, *tags = typing.get_args(annotation)
        found = [t[6:].strip() for t in tags if isinstance(t, str) and t.startswith("table:")]
        return _annotation(inner, function)[0], found[0] if found else None
    if typing.get_origin(annotation) in (typing.Union, types.UnionType):
        return [k for a in typing.get_args(annotation) for k in _annotation(a, function)[0]], None
    return [annotation], None


def _outputs(value: Any, recorder: Recorder) -> None:
    if isinstance(value, DataFrame):
        recorder.outputs += 1
    elif isinstance(value, dict):
        _outputs(list(value.values()), recorder)
    elif isinstance(value, list | tuple):
        for item in value:
            _outputs(item, recorder)


def _tag(function: Any, start: str) -> str:
    """What ``-> Annotated[DataFrame, "key:a, b"]`` says of the result, after ``key:``."""
    annotation, tags = inspect.signature(function).return_annotation, []
    if isinstance(annotation, str):
        try:
            annotation = eval(annotation, getattr(function, "__globals__", {}))
        except Exception:  # a name imported for type checkers only
            tags = re.findall(r"""["']((?:key|table):[^"']*)["']""", annotation)
    if typing.get_origin(annotation) is typing.Annotated:
        tags = [t for t in typing.get_args(annotation)[1:] if isinstance(t, str)]
    return next((t[len(start) :].strip() for t in tags if t.startswith(start)), "")


def _check_result(returned: Any, request: Request, function: Any, recorder: Recorder) -> None:
    """Compare what was returned with what it should be."""
    key = request.key or tuple(k.strip() for k in _tag(function, "key:").split(",") if k.strip())
    name = request.returns or _tag(function, "table:")
    if not key and not name:
        return
    if not isinstance(returned, DataFrame):
        message = f"{request.function.name} returns no single DataFrame to compare"
        _problem(recorder, "not-checked", message)
        return
    relation = recorder.read(returned.expression, record=False)
    if table := find_table(recorder.tables, name) if name else None:
        found = list(differences(relation, table, "the result", stored=False))
        recorder.findings += [Finding(*difference) for difference in found]
        if not found:
            recorder.proven.append(f"the result matches {table.name}")
    elif name and not request.returns:
        _table(recorder, name, "")
    if key:
        _check_key(relation, key, recorder)


def _check_key(relation: Relation, key: tuple[str, ...], recorder: Recorder) -> None:
    """Report a result that may have two rows with one value in these columns."""
    names, columns = [name.lower() for name in key], ", ".join(key)
    for name in key:
        if name.lower() not in [output.name.lower() for output in relation]:
            recorder.findings.append(
                Finding("unknown-column", ERROR, f"the result has no column {name}, of its key")
            )
            return
    if relation.facts.unique(names, names):
        recorder.proven.append(f"the result has one row per {columns}")
        return
    _problem(recorder, "output-key", repeats("the result", key))


def _as_table(relation: Relation, names: list[str]) -> Table:
    """What was inferred, with the smallest key. ``names`` are spelled as the user does."""
    facts = relation.facts
    shown = dict(zip((output.name for output in relation), names, strict=True))
    columns = tuple(Column(shown[o.name], o.type, o.name not in facts.required) for o in relation)
    found = [k for k in facts.keys if k.columns and k.columns <= shown.keys()]
    found.sort(key=lambda k: (not k.columns <= facts.required, len(k.columns), sorted(k.columns)))
    kept = [
        Key(
            tuple(shown[o.name] for o in relation if o.name in k.columns),
            k.columns <= facts.required,
        )
        for k in found[:1]
    ]
    return Table("", columns, tuple(kept), stored=False)


def _explain(error: BaseException, recorder: Recorder) -> None:
    """Turn what stopped the function into a finding, unless it is one already."""
    cause: BaseException | None = error
    while cause is not None:
        finding = getattr(cause, "finding", None)
        if isinstance(finding, Finding):
            if finding not in recorder.findings:
                recorder.findings.append(finding)
            return
        cause = cause.__cause__ or cause.__context__
    message = f"it stopped with {type(error).__name__}: {error}"
    file, line = None, None
    for frame in traceback.extract_tb(error.__traceback__):
        library = frame.filename.startswith(("<", *layer._LIBRARIES))
        if not library and is_code(frame.filename):
            file, line = shorten(frame.filename), frame.lineno
    recorder.findings.append(Finding("not-checked", ERROR, message, file, line))
