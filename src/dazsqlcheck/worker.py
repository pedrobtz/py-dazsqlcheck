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
from pathlib import Path
from typing import Any

from dazsqlcheck import layer, readers
from dazsqlcheck.check import Request, Result
from dazsqlcheck.layer import DataFrame, Recorder, Session, is_code, open_table, shorten
from dazsqlcheck.report import ERROR, Finding


def main(question: str, answer: str) -> None:
    """Read a request from one file and write the result to another."""
    request: Request = pickle.loads(Path(question).read_bytes())
    Path(answer).write_bytes(pickle.dumps(trace(request)))


def trace(request: Request) -> Result:
    """Run the function and collect what was found."""
    recorder = Recorder(request.tables, request.relationships)
    result = Result(recorder.findings, [], recorder.proven)
    try:
        session = layer.install(recorder)
        readers.install(request.readers, request.writers, recorder, session)
        function = _function(request)
        arguments = _bind(function, request, recorder, session, result.bindings)
        if arguments is not None:
            returned = function(**arguments)
            _outputs(returned, recorder)
            for merge in recorder.waiting:
                with recorder.at(merge._place):
                    recorder.add(
                        "not-checked", ERROR, "a merge without execute() does nothing: not checked"
                    )
            if key := request.key or _declared_key(function):
                _check_key(returned, key, recorder, request.name)
            if not (recorder.outputs or recorder.joins or recorder.findings):
                message = "nothing to check: it returned no DataFrame, and it wrote and joined none"
                recorder.findings.append(Finding("not-checked", ERROR, message))
    except (Exception, SystemExit) as error:
        _explain(error, recorder)
    return result


def _function(request: Request) -> Any:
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
    function: Any, request: Request, recorder: Recorder, session: Any, bindings: list[str]
) -> dict[str, Any] | None:
    """Give each parameter its table or value, or report why one has none."""
    values = pickle.loads(request.arguments)
    parameters = inspect.signature(function).parameters
    before = len(recorder.findings)

    def problem(rule: str, message: str) -> None:
        recorder.findings.append(Finding(rule, ERROR, message))

    takes_any = any(p.kind is p.VAR_KEYWORD for p in parameters.values())
    for name in (*request.bindings, *values):
        if name not in parameters and not takes_any:
            problem("not-checked", f"{request.name} has no parameter {name}")
    arguments = {k: v for k, v in values.items() if k in parameters or takes_any}
    for name, parameter in parameters.items():
        if name in values or parameter.kind in (parameter.VAR_KEYWORD, parameter.VAR_POSITIONAL):
            continue
        kinds, tag = _annotation(parameter.annotation, function)
        by_name = any(kind is DataFrame for kind in kinds) and name in recorder.stored
        if name in request.bindings:
            table, how = request.bindings[name], "test"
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
            problem(
                "not-checked",
                f"parameter {name} has no table and no value. Give {name}='<table>' or "
                f"args={{'{name}': ...}}",
            )
            continue
        inside = recorder.find(table)
        if inside is None:
            names = [t.name for t in recorder.tables]
            hint = layer.did_you_mean(table, names)
            problem("unknown-table", f"{name}: no table {table} in the contract{hint}")
            continue
        bindings.append(f"{name} <- {table} ({how})")
        arguments[name] = open_table(recorder, session, inside)
    return arguments if len(recorder.findings) == before else None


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


def _declared_key(function: Any) -> tuple[str, ...]:
    """The columns that ``-> Annotated[DataFrame, "key:a, b"]`` names."""
    annotation, tags = inspect.signature(function).return_annotation, []
    if isinstance(annotation, str):
        try:
            annotation = eval(annotation, getattr(function, "__globals__", {}))
        except Exception:  # a name imported for type checkers only
            tags = re.findall(r"""["'](key:[^"']*)["']""", annotation)
    if typing.get_origin(annotation) is typing.Annotated:
        tags = [t for t in typing.get_args(annotation)[1:] if isinstance(t, str)]
    found = next((t[4:] for t in tags if t.startswith("key:")), "")
    return tuple(name.strip() for name in found.split(",") if name.strip())


def _check_key(returned: Any, key: tuple[str, ...], recorder: Recorder, function: str) -> None:
    """Report a result that may have two rows with one value in these columns."""
    if not isinstance(returned, DataFrame):
        message = f"{function} should have a key, and returns no single DataFrame to look at"
        recorder.findings.append(Finding("not-checked", ERROR, message))
        return
    relation = recorder.read(returned.expression, record=False)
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
    message = f"the result may have several rows with one value of {columns}, or with NULL in it"
    recorder.findings.append(Finding("output-key", ERROR, message))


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
