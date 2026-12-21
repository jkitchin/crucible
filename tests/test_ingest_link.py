"""ingest --link: a source that is a symlink to the user's own file."""

import json
import os
import shutil

import pytest
from click.testing import CliRunner

from crucible import ingest as ingest_module
from crucible.cli import cli
from crucible.database import CrucibleDB
from test_bib_library import bib, pdfs  # noqa: F401
from test_data_loss_ingest import bib_keys, cite_key, kb, run  # noqa: F401

PDFS = ".crucible/sources/external/pdfs"
TEXT = "A Paper About Links\nbody\n"


@pytest.fixture
def paper(pdfs):  # noqa: F811
    return pdfs("paper.pdf", TEXT)


@pytest.fixture
def linked(kb, paper):  # noqa: F811
    run("ingest", str(paper), "--link", "--key", "p1")
    return kb / PDFS / "paper.pdf"


def rows(root):
    db = CrucibleDB(root / ".crucible/crucible.db")
    try:
        return db.list_sources()
    finally:
        db.close()


def lint(kind):
    return [i for i in json.loads(run("lint", "--json", ok=False).output)
            if i["type"] == kind]


def test_link_is_stored_and_the_original_untouched(kb, paper):  # noqa: F811
    before = paper.read_bytes(), paper.stat().st_mtime_ns
    result = run("ingest", str(paper), "--link")
    stored = kb / PDFS / "paper.pdf"
    assert stored.is_symlink() and stored.resolve() == paper.resolve()
    assert f"Links to: {paper.resolve()}" in result.output
    sidecar = stored.with_suffix(".txt")
    assert sidecar.read_text() == TEXT and not sidecar.is_symlink()
    assert bib(kb)[cite_key(result)].get("file") == f"{PDFS}/paper.pdf"
    assert (paper.read_bytes(), paper.stat().st_mtime_ns) == before
    assert os.listdir(paper.parent) == ["paper.pdf"]
    run("sync")
    assert len(rows(kb)) == 1


def test_default_is_still_a_copy(kb, paper):  # noqa: F811
    run("ingest", str(paper))
    assert not (kb / PDFS / "paper.pdf").is_symlink()


def test_batch_links(kb, pdfs, tmp_path):  # noqa: F811
    pdfs("a.pdf", "first")
    pdfs("b.pdf", "second")
    run("ingest", str(tmp_path / "papers/*.pdf"), "--link")
    assert all((kb / PDFS / n).is_symlink() for n in ("a.pdf", "b.pdf"))


def test_ingesting_a_linked_file_again_is_a_duplicate(kb, linked, paper):  # noqa: F811
    for args in ([], ["--link"]):
        assert "Already ingested" in run("ingest", str(paper), *args).output
    assert linked.is_symlink() and len(rows(kb)) == 1


def test_delete_removes_only_the_link(kb, linked, paper):  # noqa: F811
    result = run("delete", "p1", "--yes", "--file")
    assert "is kept" in result.output
    assert not os.path.lexists(linked) and not linked.with_suffix(".txt").exists()
    assert paper.exists()


def test_delete_removes_a_broken_link(kb, linked, paper):  # noqa: F811
    paper.unlink()
    run("delete", "p1", "--yes", "--file")
    assert not os.path.lexists(linked) and not linked.with_suffix(".txt").exists()


def test_delete_leaves_entries_that_name_the_original(kb, linked, paper):  # noqa: F811
    bibfile = kb / ".crucible/references.bib"
    bibfile.write_text(bibfile.read_text() + f"\n@misc{{mine,\n  file = {{{paper}}}\n}}\n")
    run("delete", "p1", "--yes", "--file")
    assert bib(kb)["mine"].get("file") == str(paper)
    assert bib(kb)["p1"].get("file") is None


@pytest.mark.parametrize("flags", [[], ["--link"]])
@pytest.mark.parametrize("rebuild", [False, True])
def test_moved_original_is_reported_and_relinked(kb, linked, paper, tmp_path, flags, rebuild):  # noqa: F811
    moved = tmp_path / "elsewhere" / "paper.pdf"
    moved.parent.mkdir()
    shutil.move(paper, moved)
    (issue,) = lint("missing_source_file")
    assert str(paper.resolve()) in issue["message"]
    if rebuild:   # the rows then have no content hash
        (kb / ".crucible/crucible.db").unlink()
        run("sync")
    result = run("ingest", str(moved), *flags)
    assert cite_key(result) == "p1"
    assert linked.is_symlink() and linked.resolve() == moved.resolve()
    assert bib_keys(kb) == ["p1"] and len(rows(kb)) == 1
    assert lint("missing_source_file") == []


def test_failed_repair_keeps_the_old_link(kb, linked, paper, tmp_path, monkeypatch):  # noqa: F811
    old = os.readlink(linked)
    moved = tmp_path / "paper.pdf"
    shutil.move(paper, moved)

    def fail(*args, **kwargs):
        raise OSError("disk full")
    monkeypatch.setattr(CrucibleDB, "update_source", fail)
    assert run("ingest", str(moved), ok=False).exit_code != 0
    assert os.readlink(linked) == old


def test_edited_original(kb, linked, paper):  # noqa: F811
    paper.write_text(TEXT + "annotated")
    (issue,) = lint("modified_source")
    assert "was edited" in issue["message"]
    result = run("ingest", str(paper), "--link", ok=False)
    assert result.exit_code == 1 and "already linked as source p1" in result.output
    run("ingest", str(paper), "--key", "p2")
    copy = kb / bib(kb)["p2"].get("file")
    assert copy.name == "paper_1.pdf" and not copy.is_symlink()
    assert linked.is_symlink() and len(rows(kb)) == 2


def test_a_link_the_user_made_is_used_in_place(kb, paper):  # noqa: F811
    stored = kb / PDFS / "paper.pdf"
    stored.symlink_to(paper)
    run("ingest", str(stored))
    assert os.listdir(kb / PDFS).count("paper_1.pdf") == 0
    assert stored.is_symlink() and len(rows(kb)) == 1


def test_failed_ingest_leaves_no_link(kb, paper, monkeypatch):  # noqa: F811
    def fail(*args, **kwargs):
        raise OSError("disk full")
    monkeypatch.setattr(ingest_module, "_add_or_adopt_source", fail)
    assert run("ingest", str(paper), "--link", ok=False).exit_code != 0
    assert os.listdir(kb / PDFS) == [] and paper.exists()


def test_what_cannot_be_linked(kb, linked, tmp_path):  # noqa: F811
    data = tmp_path / "d.csv"
    data.write_text("1,2")
    for args, message in [
        ([str(data)], "--no-shareable"),
        ([str(data), "--shareable"], "cannot be used with --shareable"),
        (["-"], "needs a file"),
        (["https://example.com/x.pdf"], "needs a file"),
    ]:
        result = run("ingest", *args, "--link", ok=False)
        assert result.exit_code != 0 and message in result.output
    stored = kb / ".crucible/stray.pdf"
    stored.write_text("in here")
    assert "already inside" in run("ingest", str(stored), "--link", ok=False).output
    run("ingest", str(data), "--link", "--no-shareable")
    assert len(rows(kb)) == 2


# merge -----------------------------------------------------------------------

@pytest.fixture
def target(kb, linked, tmp_path, monkeypatch):  # noqa: F811
    root = tmp_path / "target"
    root.mkdir()
    assert CliRunner().invoke(cli, ["init", "--root", str(root)]).exit_code == 0
    monkeypatch.chdir(root)
    return root


def test_merge_keeps_the_link(kb, target, paper):  # noqa: F811
    run("merge", str(kb), "--yes")
    stored = target / PDFS / "paper.pdf"
    assert stored.is_symlink() and stored.resolve() == paper.resolve()
    assert stored.with_suffix(".txt").read_text() == TEXT
    assert paper.exists()


@pytest.mark.parametrize("tamper", ["edited", "unsealed", "retargeted"])
def test_merge_refuses_a_link_its_entry_does_not_vouch_for(kb, target, paper, tmp_path, tamper):  # noqa: F811
    link = kb / PDFS / "paper.pdf"
    if tamper == "edited":
        paper.write_text("changed")
    elif tamper == "unsealed":
        bibfile = kb / ".crucible/references.bib"
        bibfile.write_text(bibfile.read_text().replace("sha256", "note"))
    else:
        secret = tmp_path / "id_rsa"
        secret.write_text("secret")
        link.unlink()
        link.symlink_to(secret)
    result = run("merge", str(kb), "--yes", ok=False)
    assert result.exit_code != 0 and "resolves outside" in result.output
    assert os.listdir(target / PDFS) == []
