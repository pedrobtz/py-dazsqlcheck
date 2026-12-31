"""What the documentation says is so: its examples are run, and its rules are those of the code."""

import re
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
from ruamel.yaml import YAML
from shop import rules

import dazsqlcheck as dsc
from dazsqlcheck.cli import main
from dazsqlcheck.project import _KINDS, _OPTIONS

ROOT = Path(__file__).parent.parent
GUIDE = ROOT / "user_guide"
FINDINGS = (GUIDE / "findings.qmd").read_text(encoding="utf-8")
SECTIONS = {
    part.partition("\n")[0]: re.findall(r"```python\n(.*?)```", part, re.S)
    for part in re.split(r"^### ", FINDINGS, flags=re.M)[1:]
}


def test_every_rule_is_described():
    source = "".join(p.read_text(encoding="utf-8") for p in (ROOT / "src").rglob("*.py"))
    # A rule is what goes before a severity, or what stops the job.
    named = re.findall(r'"([a-z-]+)",\s*(?:ERROR|WARNING)\b', source)
    named += re.findall(r'(?:fail|_problem)\(\s*(?:recorder,\s*)?"([a-z-]+)"', source)
    assert set(named) == set(SECTIONS)


@pytest.mark.parametrize("rule", [rule for rule, blocks in SECTIONS.items() if blocks])
def test_the_first_example_is_reported_and_the_second_is_not(job, rule):
    wrong, *right = SECTIONS[rule]
    report = job(wrong)
    also = ["many-to-many"] if rule == "join-type" else []  # the page says so
    assert rules(report) == [rule, *also], str(report)
    assert report.findings[0].severity in FINDINGS.partition(f"### {rule}\n")[2][:20].lower()
    for source in right:
        report = job(source)
        assert rules(report) == [], str(report)


def test_the_change_log_has_the_version():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    changes = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    version = project["version"]
    heading = "Unreleased\n" if ".dev" in version else f"{version} ("
    assert re.search(r"^## (.*\n)", changes, re.MULTILINE)[1].startswith(heading)


def test_get_started_happens_as_it_says(tmp_path, monkeypatch):
    page = (GUIDE / "get-started.qmd").read_text(encoding="utf-8")
    ((contract,), (wrong, test, right), (said,)) = (
        re.findall(rf"```{kind}\n(.*?)```", page, re.S) for kind in ("yaml", "python", "text")
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.setenv("PYTHONDONTWRITEBYTECODE", "1")
    (tmp_path / "contract.yaml").write_text(contract, encoding="utf-8")
    (tmp_path / "test_jobs.py").write_text(test, encoding="utf-8")
    # The page installs no PySpark, so its test may not need any.
    (tmp_path / "conftest.py").write_text("import sys\n\nsys.modules['pyspark'] = None\n")
    pytest_ = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"]
    for source, expected in ((wrong, said), (right, None)):
        (tmp_path / "jobs.py").write_text(source, encoding="utf-8")
        done = subprocess.run(pytest_, capture_output=True, text=True, encoding="utf-8")
        assert done.returncode == (1 if expected else 0), done.stdout
        assert ("fan-out  jobs.py:9" in done.stdout) == bool(expected), done.stdout
        loaded = dsc.load_contract("contract.yaml")
        report = dsc.check("jobs:spent", loaded, key="customer_id")
        if expected:
            assert not report.ok
            assert str(report).strip() == expected.strip()
        else:
            assert report.findings == (), str(report)


def test_the_site_has_every_page_and_public_name():
    site = YAML(typ="safe").load(ROOT / "great-docs.yml")
    pages = [page for part in site["user_guide"] for page in part["contents"]]
    assert sorted(pages) == sorted(path.name for path in GUIDE.iterdir())
    names = [name for part in site["reference"] for name in part["contents"]]
    assert sorted(names) == sorted(set(dsc.__all__) - {"__version__"})


def test_the_command_line_page_has_every_command_and_setting():
    page = (GUIDE / "command-line.qmd").read_text(encoding="utf-8")
    commands = re.findall(r"^\| `([a-z]+)` \|", page.partition("## Settings")[0], re.M)
    assert commands == ["init", "verify", "list", "check", "explain", "infer"]
    for command in commands:
        with pytest.raises(SystemExit, match="0"):
            main([command, "--help"])
    settings = page.partition("## Settings")[2]
    assert all(f"`{name}" in settings for name in (*_KINDS, *_OPTIONS))


@pytest.mark.parametrize("page", ["README.md", *(f"user_guide/{p.name}" for p in GUIDE.iterdir())])
def test_links_reach_a_file(page):
    text = (ROOT / page).read_text(encoding="utf-8")
    ours = "https://github.com/pedrobtz/py-dazsqlcheck/"
    guide = "https://pedrobtz.github.io/py-dazsqlcheck/user-guide/"
    for link in re.findall(r"\]\(([^)]+)\)", text):
        if found := re.match(ours + r"(?:blob|tree)/main/([^#]+)", link):
            assert (ROOT / found[1]).exists(), link
        elif link.startswith(guide):
            assert (GUIDE / link[len(guide) :].replace(".html", ".qmd")).is_file(), link
        elif not link.startswith("https://"):
            # PyPI shows the README too, where a link to a file leads nowhere.
            assert page != "README.md", link
            assert (GUIDE / link).is_file(), link
