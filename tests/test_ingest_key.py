"""Choosing a source's cite key: ingest --key and --keep-key."""

import pytest

from crucible.orgparse import is_citable_key
from test_data_loss_ingest import bib_keys, cite_key, kb, run  # noqa: F401

ENTRY = "@article{Doe-2019-real, author={Doe, J.}, title={Real}, year={2019}}"


@pytest.fixture
def note(tmp_path):
    path = tmp_path / "note.org"
    path.write_text("first")
    return path


def files(root):
    return sorted(p for p in (root / ".crucible/sources").rglob("*") if p.is_file())


def test_keep_key_uses_the_entrys_key(kb, note, tmp_path):  # noqa: F811
    bib = tmp_path / "paper.bib"
    bib.write_text(ENTRY)
    result = run("ingest", str(note), "--bibtex", f"@{bib}", "--keep-key")
    assert cite_key(result) == "Doe-2019-real"
    assert bib_keys(kb) == ["Doe-2019-real"]
    run("sync")
    assert bib_keys(kb) == ["Doe-2019-real"]
    assert "Doe-2019-real" in run("source", "Doe-2019-real").output


def test_supplied_key_is_still_replaced_by_default(kb, note):  # noqa: F811
    assert cite_key(run("ingest", str(note), "--bibtex", ENTRY)) == "doe2019"


def test_key_overrides_generated_and_supplied_keys(kb, note):  # noqa: F811
    result = run("ingest", str(note), "--bibtex", ENTRY, "--key", "mine:2019")
    assert cite_key(result) == "mine:2019"
    assert bib_keys(kb) == ["mine:2019"]


def test_key_in_use_is_refused_and_writes_nothing(kb, note, tmp_path):  # noqa: F811
    run("ingest", str(note), "--key", "mine")
    bib = kb / ".crucible/references.bib"
    before = files(kb), bib.read_text()
    other = tmp_path / "other.org"
    other.write_text("second")
    result = run("ingest", str(other), "--key", "mine", ok=False)
    assert result.exit_code != 0
    assert "already used" in result.output
    assert (files(kb), bib.read_text()) == before


@pytest.mark.parametrize("key", ["", "a b", "a,b", "a;b", "a}", "smith2024."])
def test_uncitable_key_is_refused(kb, note, key):  # noqa: F811
    assert not is_citable_key(key)
    result = run("ingest", str(note), "--key", key, ok=False)
    assert result.exit_code != 0
    assert "cannot be used as a cite key" in result.output
    assert files(kb) == []


def test_existing_source_keeps_its_key(kb, note):  # noqa: F811
    run("ingest", str(note), "--key", "mine")
    result = run("ingest", str(note), "--key", "other")
    assert cite_key(result) == "mine"
    assert "other was not used" in result.output
    assert bib_keys(kb) == ["mine"]


def test_key_already_cited_in_the_wiki_is_used_with_a_warning(kb, note):  # noqa: F811
    (kb / ".crucible/wiki/concepts/c.org").write_text("#+TITLE: C\n\n* C\nSee cite:mine.\n")
    result = run("ingest", str(note), "--key", "mine")
    assert cite_key(result) == "mine"
    assert "already cite mine" in result.output


@pytest.mark.parametrize("args, message", [
    (["--keep-key"], "needs --bibtex"),
    (["--keep-key", "--key", "k", "--bibtex", ENTRY], "cannot be used together"),
])
def test_conflicting_options(kb, note, args, message):  # noqa: F811
    result = run("ingest", str(note), *args, ok=False)
    assert result.exit_code == 2
    assert message in result.output


def test_key_is_refused_with_several_files(kb, note, tmp_path):  # noqa: F811
    other = tmp_path / "other.org"
    other.write_text("second")
    result = run("ingest", str(note), str(other), "--key", "k", ok=False)
    assert result.exit_code == 2
    assert "--key" in result.output
