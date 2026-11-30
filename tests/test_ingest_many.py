"""`crucible ingest` with several sources, as a shell expands *.pdf into."""

import re

import pytest
from click.testing import CliRunner

from crucible.cli import cli


@pytest.fixture
def project(tmp_path, registry, monkeypatch):
    root = tmp_path / "kb"
    root.mkdir()
    monkeypatch.chdir(root)
    r = CliRunner().invoke(cli, ["init", "--root", str(root)])
    assert r.exit_code == 0, r.output
    inbox = root / "inbox"
    inbox.mkdir()
    for name in ("alpha", "beta", "gamma"):
        (inbox / f"{name}.md").write_text(f"# {name.title()} notes\n\nAbout {name}.\n")
    return root


def ingest(*args, input=None):
    return CliRunner().invoke(cli, ["ingest", *args], input=input)


def stored(root):
    return sorted(p.name for p in (root / ".crucible" / "sources").rglob("*.md"))


def test_several_files_as_a_shell_expands_them(project):
    files = [str(project / "inbox" / f"{n}.md") for n in ("alpha", "beta", "gamma")]
    r = ingest(*files, "--type", "notebook")
    assert r.exit_code == 0, r.output
    assert "Ingesting 3 files..." in r.output
    assert stored(project) == ["alpha.md", "beta.md", "gamma.md"]


def test_mixed_files_and_globs_without_duplicates(project):
    r = ingest("inbox/alpha.md", "inbox/*.md", "--type", "notebook")
    assert r.exit_code == 0, r.output
    assert "Ingesting 3 files..." in r.output
    assert stored(project) == ["alpha.md", "beta.md", "gamma.md"]


def test_bad_files_are_skipped_and_the_rest_go_on(project):
    (project / "inbox" / "sub").mkdir()
    r = ingest("inbox/alpha.md", "inbox/missing.md", "inbox/sub", "inbox/beta.md",
               "--type", "notebook")
    assert r.exit_code == 0, r.output
    assert "SKIP inbox/missing.md: not found" in r.output
    assert "SKIP inbox/sub: a directory" in r.output
    assert stored(project) == ["alpha.md", "beta.md"]


def test_duplicates_are_reported(project):
    assert ingest("inbox/alpha.md", "--type", "notebook").exit_code == 0
    r = ingest("inbox/alpha.md", "inbox/beta.md", "--type", "notebook")
    assert r.exit_code == 0, r.output
    assert "DUP  " in r.output
    assert stored(project) == ["alpha.md", "beta.md"]


def test_per_source_options_are_refused_for_several(project):
    for opt in (["--title", "T"], ["--doi", "10.1/x"], ["--url", "https://e.x/a"]):
        r = ingest("inbox/alpha.md", "inbox/beta.md", *opt)
        assert r.exit_code == 2
        assert "describe a single source" in r.output
    assert stored(project) == []


def test_url_or_stdin_must_be_alone(project):
    for odd in ("-", "https://example.com/a"):
        r = ingest("inbox/alpha.md", odd)
        assert r.exit_code == 2
        assert "must be the only source" in r.output


def test_a_glob_matching_nothing(project):
    r = ingest("inbox/*.pdf")
    assert r.exit_code == 1
    assert "no files matched inbox/*.pdf" in r.output
    r = ingest("inbox/*.pdf", "inbox/alpha.md", "--type", "notebook")
    assert r.exit_code == 0, r.output
    assert "Warning: no files matched inbox/*.pdf" in r.output
    assert stored(project) == ["alpha.md"]


def test_one_source_and_stdin_are_unchanged(project):
    r = ingest("inbox/alpha.md", "--type", "notebook", "--title", "Alpha by hand")
    assert r.exit_code == 0, r.output
    assert "Ingested: Alpha by hand" in r.output
    r = ingest("--type", "notebook", "-t", "From stdin", input="# Piped\n\nText.\n")
    assert r.exit_code == 0, r.output
    assert "Ingested: From stdin" in r.output


def test_several_then_distill(project, tmp_path):
    import shlex
    import sys
    log = tmp_path / "keys.log"
    script = tmp_path / "agent.py"
    script.write_text(
        "import re, sys\n"
        "key = re.search(r'^Cite key: (\\S+)$', sys.argv[1], re.M).group(1)\n"
        f"open({str(log)!r}, 'a').write(key + '\\n')\n")
    agent = f"{shlex.quote(sys.executable)} {shlex.quote(str(script))} {{prompt}}"
    r = ingest("inbox/alpha.md", "inbox/beta.md", "--type", "notebook",
               "--distill", "--agent", agent)
    # The stand-in agent writes no article, so neither counts as distilled,
    # but both were handed to it.
    assert len(log.read_text().split()) == 2
    assert re.search(r"Distilled 0 of 2 source\(s\)", r.output)
