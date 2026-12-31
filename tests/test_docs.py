"""What the documentation says is so: its examples are run, and its rules are those of the code."""

import re
import tomllib
from pathlib import Path

import pytest
from shop import rules

ROOT = Path(__file__).parent.parent
FINDINGS = (ROOT / "docs" / "findings.md").read_text(encoding="utf-8")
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
    assert f"\n## {project['version']}\n" in changes


@pytest.mark.parametrize("page", ["README.md", "docs/findings.md"])
def test_links_reach_a_file_and_work_on_pypi(page):
    text = (ROOT / page).read_text(encoding="utf-8")
    ours = "https://github.com/pedrobtz/py-dazsqlcheck/"
    for link in re.findall(r"\]\(([^)]+)\)", text):
        assert link.startswith(("https://", "#")), link
        if found := re.match(ours + r"(?:blob|tree)/main/([^#]+)", link):
            assert (ROOT / found[1]).exists(), link
