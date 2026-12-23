"""PDF text extractors (#63): the sidecar's text, not the DOI and title checks."""

import sys

import pytest

from crucible import extractors
from test_bib_library import pdfs  # noqa: F401
from test_data_loss_ingest import bib_keys, cite_key, kb, run  # noqa: F401
from test_user_config import user_config  # noqa: F401

PAPER = "Real Oxygen Catalysts\nJane Doe\ndoi:10.1021/real.1\nBody text.\n"

# Prints Markdown without the DOI, as a layout extractor that drops page
# headers would; with --out DIR, writes it to DIR/nested/<stem>.md instead.
FAKE = r'''
import pathlib, sys
args = sys.argv[1:]
if args[0] == "fail":
    sys.exit("it broke")
src = pathlib.Path(args[0])
text = "# Real Oxygen Catalysts\n\n| a | b |\n|---|---|\n| 1 | 2 |\n"
if len(args) > 2 and args[1] == "--out":
    out = pathlib.Path(args[2]) / "nested"
    out.mkdir()
    (out / (src.stem + ".md")).write_text(text)
    (out / "small.md").write_text("x")
else:
    print(text)
'''


@pytest.fixture
def fake(tmp_path):
    script = tmp_path / "fake_extract.py"
    script.write_text(FAKE)
    return f"{sys.executable} {script}"


def sidecar(kb, name):  # noqa: F811
    return (kb / ".crucible/sources/external/pdfs" / name).read_text()


def test_extractor_makes_the_sidecar_but_not_the_doi(kb, pdfs, fake):  # noqa: F811
    paper = pdfs("paper.pdf", PAPER)
    result = run("ingest", str(paper), "--extractor", fake + " {input}")
    assert "(by " in result.output
    text = sidecar(kb, "paper.txt")
    assert text.startswith("# Real Oxygen Catalysts") and "| 1 | 2 |" in text
    # The DOI was found in pdftotext's text, which the sidecar lacks.
    bib = (kb / ".crucible/references.bib").read_text()
    assert "10.1021/real.1" in bib


def test_extractor_that_writes_a_folder(kb, pdfs, fake):  # noqa: F811
    paper = pdfs("paper.pdf", PAPER)
    run("ingest", str(paper), "--extractor", fake + " {input} --out {output}")
    assert sidecar(kb, "paper.txt").startswith("# Real Oxygen Catalysts")


@pytest.mark.parametrize("command, message", [
    ("fail {input}", "failed (exit 1) it broke"),
    ("no-such-pdf-tool {input}", "no-such-pdf-tool is not installed"),
])
def test_failing_extractor_falls_back_to_pdftotext(kb, pdfs, fake, command, message):  # noqa: F811
    if command.startswith("fail"):
        command = f"{fake} {command}"
    paper = pdfs("paper.pdf", PAPER)
    result = run("ingest", str(paper), "--extractor", command)
    assert message in result.output and "stored pdftotext's text instead" in result.output
    assert sidecar(kb, "paper.txt").startswith("Real Oxygen Catalysts\nJane Doe")


def test_only_pdfs_use_the_extractor(kb, tmp_path):  # noqa: F811
    note = tmp_path / "note.md"
    note.write_text("# A note\n")
    run("ingest", str(note), "--extractor", "no-such-pdf-tool {input}")
    assert "A note" in (kb / ".crucible/sources/external/web/note.txt").read_text()


def test_user_config_names_the_extractor(kb, pdfs, fake, user_config):  # noqa: F811
    user_config(f'pdf_extractor = "{fake} {{input}}"\nextract_timeout = 30\n')
    run("ingest", str(pdfs("paper.pdf", PAPER)))
    assert sidecar(kb, "paper.txt").startswith("# Real Oxygen Catalysts")
    # --extractor pdftotext overrides it.
    run("ingest", str(pdfs("other.pdf", "Other paper\n")), "--extractor", "pdftotext")
    assert sidecar(kb, "other.txt").startswith("Other paper")


@pytest.mark.parametrize("text, message", [
    ('pdf_extractor = "pdf2md"', "Unknown extractor 'pdf2md'"),
    ("pdf_extractor = 3", "must be a string"),
    ("extract_timeout = 0", "must be a number of seconds"),
])
def test_bad_extractor_settings(kb, pdfs, user_config, text, message):  # noqa: F811
    user_config(text + "\n")
    result = run("ingest", str(pdfs("paper.pdf", PAPER)), ok=False)
    assert result.exit_code == 1 and message in result.output
    assert bib_keys(kb) == []


def test_unknown_extractor_option_is_a_usage_error(kb, pdfs):  # noqa: F811
    result = run("ingest", str(pdfs("paper.pdf", PAPER)), "--extractor", "pdf2md", ok=False)
    assert result.exit_code == 2 and "Unknown extractor" in result.output


def test_templates():
    assert extractors.template("pdftotext") == []
    assert extractors.template("docling")[0] == "docling"
    assert extractors.describe(None) == "pdftotext"
    with pytest.raises(ValueError, match="Cannot read"):
        extractors.template("tool '{input}")
    with pytest.raises(ValueError, match="with {input}"):
        extractors.template("tool --stdin")


# reextract ------------------------------------------------------------------

def test_reextract_replaces_the_sidecar(kb, pdfs, fake):  # noqa: F811
    key = cite_key(run("ingest", str(pdfs("paper.pdf", PAPER))))
    assert sidecar(kb, "paper.txt").startswith("Real Oxygen")
    result = run("reextract", key, "--extractor", fake + " {input}")
    assert "Extracted 1 of 1" in result.output
    assert sidecar(kb, "paper.txt").startswith("# Real Oxygen")
    # The recorded hash was updated, so the new sidecar is still crucible's.
    run("reextract", key)
    assert sidecar(kb, "paper.txt").startswith("Real Oxygen")


def test_reextract_keeps_the_sidecar_when_the_extractor_fails(kb, pdfs, fake):  # noqa: F811
    key = cite_key(run("ingest", str(pdfs("paper.pdf", PAPER))))
    result = run("reextract", key, "--extractor", f"{fake} fail {{input}}", ok=False)
    assert result.exit_code == 1 and "FAIL" in result.output
    assert sidecar(kb, "paper.txt").startswith("Real Oxygen")


def test_reextract_leaves_a_users_own_text_alone(kb, pdfs, fake):  # noqa: F811
    key = cite_key(run("ingest", str(pdfs("paper.pdf", PAPER))))
    path = kb / ".crucible/sources/external/pdfs/paper.txt"
    path.write_text("my own notes")
    result = run("reextract", "--all", "--extractor", fake + " {input}")
    assert "SKIP" in result.output and path.read_text() == "my own notes"
    run("reextract", key, "--extractor", fake + " {input}", "--force")
    assert path.read_text().startswith("# Real Oxygen")


def test_reextract_needs_sources(kb):  # noqa: F811
    result = run("reextract", ok=False)
    assert result.exit_code == 2
