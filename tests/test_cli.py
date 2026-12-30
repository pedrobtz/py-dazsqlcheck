import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from dazsqlcheck.cli import main


def project_version() -> str:
    pyproject = Path(__file__).parents[1] / "pyproject.toml"
    return tomllib.loads(pyproject.read_text(encoding="utf-8"))["project"]["version"]


def test_version_is_the_one_in_pyproject(capsys):
    with pytest.raises(SystemExit) as stop:
        main(["--version"])
    assert stop.value.code == 0
    assert capsys.readouterr().out == f"dazsqlcheck {project_version()}\n"


def test_unknown_argument_exits_with_a_usage_error(capsys):
    with pytest.raises(SystemExit) as stop:
        main(["--no-such-option"])
    assert stop.value.code == 2
    assert "--no-such-option" in capsys.readouterr().err


def test_module_runs_the_same_command():
    done = subprocess.run(
        [sys.executable, "-m", "dazsqlcheck", "--version"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert done.stdout == f"dazsqlcheck {project_version()}\n"
