"""ingest --bibtex @library.bib, @string macros, and org-ref style keys."""

import pytest

from crucible import bibtex
from crucible import ingest as ingest_module
from crucible.ingest import generate_org_ref_key
from crucible.library import BibLibrary
from test_data_loss_ingest import bib_keys, cite_key, kb, run  # noqa: F401

LIBRARY = r"""
@string{jacs = "J. Am. Chem. Soc."}
@string(full = jacs # { (Washington)})

@article{Doe-2019-real, author={Doe, Jane}, title={Real Oxygen Catalysts},
  journal = jacs, month = jan, year={2019}, doi={10.1021/real.1}}

@article{Roe1985, author={Roe, Rick}, title={Scanned Platinum Surfaces},
  journal = full, year=1985}

@article{other2020, author={Other, A.}, title={Entirely Different Matter},
  year={2020}, doi={10.1021/other.2}}
"""


@pytest.fixture
def pdfs(tmp_path, monkeypatch):
    """Make "PDFs" whose text is the file's content."""
    monkeypatch.setattr(ingest_module, "_extract_pdf",
                        lambda path: path.read_text().partition("%%")[0])
    folder = tmp_path / "papers"
    folder.mkdir()

    def make(name, text):
        # What follows %% keeps files with no text from being identical.
        path = folder / name
        path.write_text(f"{text}%%{name}")
        return path
    return make


@pytest.fixture
def library(tmp_path):
    path = tmp_path / "library.bib"
    path.write_text(LIBRARY)
    return path


def bib(root):
    text = (root / ".crucible/references.bib").read_text()
    return {e.key: e for e in bibtex.entries(text)}


# Matching -------------------------------------------------------------------

def test_batch_matches_by_doi_and_file_name(kb, pdfs, library, tmp_path):  # noqa: F811
    pdfs("download.pdf", "Real Oxygen Catalysts\nJane Doe\ndoi:10.1021/real.1\n")
    pdfs("roe1985.pdf", "Scanned Platinum Surfaces\nRick Roe\n")
    pdfs("unknown.pdf", "Nothing in the library\n")
    result = run("ingest", str(tmp_path / "papers/*.pdf"),
                 "--bibtex", f"@{library}", "--keep-key")
    entries = bib(kb)
    assert {"Doe-2019-real", "Roe1985"} < set(entries)
    assert len(entries) == 3
    assert "matched Doe-2019-real in library.bib, by DOI 10.1021/real.1" in result.output
    assert "matched Roe1985 in library.bib, by file name" in result.output
    assert "unknown.pdf: no entry matches" in result.output
    assert library.read_text() == LIBRARY


def test_without_keep_key_the_entry_is_used_and_the_key_generated(kb, pdfs, library):  # noqa: F811
    paper = pdfs("Roe1985.pdf", "Scanned Platinum Surfaces\n")
    result = run("ingest", str(paper), "--bibtex", f"@{library}")
    assert cite_key(result) == "roe1985"
    assert bib(kb)["roe1985"].get("title") == "Scanned Platinum Surfaces"


def test_file_name_is_not_enough_when_the_text_is_another_paper(kb, pdfs, library):  # noqa: F811
    paper = pdfs("Roe1985.pdf", "Quarterly budget report\nNumbers follow\n")
    result = run("ingest", str(paper), "--bibtex", f"@{library}", "--keep-key")
    assert "Roe1985" not in bib_keys(kb)
    assert "title is not near its start" in result.output


def test_key_option_picks_the_entry(kb, pdfs, library):  # noqa: F811
    paper = pdfs("scan.pdf", "0CR n0ise\n")
    result = run("ingest", str(paper), "--bibtex", f"@{library}", "--key", "Roe1985")
    assert cite_key(result) == "Roe1985"
    assert bib(kb)["Roe1985"].get("author") == "Roe, Rick"


def test_scan_without_text_matches_by_name(kb, pdfs, library):  # noqa: F811
    result = run("ingest", str(pdfs("Roe1985.pdf", "")), "--bibtex", f"@{library}", "--keep-key")
    assert cite_key(result) == "Roe1985"
    assert "no text to check" in result.output


def test_only_pdfs_match_by_name(kb, tmp_path, library):  # noqa: F811
    data = tmp_path / "Roe1985.csv"
    data.write_text("Scanned Platinum Surfaces\n1,2\n")
    run("ingest", str(data), "--bibtex", f"@{library}", "--keep-key")
    assert "Roe1985" not in bib_keys(kb)


def test_cited_doi_is_not_a_match_nor_added_to_the_entry(kb, pdfs, library):  # noqa: F811
    text = "Scanned Platinum Surfaces\nsee also doi:10.1021/other.2\n"
    result = run("ingest", str(pdfs("Roe1985.pdf", text)),
                 "--bibtex", f"@{library}", "--keep-key")
    assert cite_key(result) == "Roe1985"
    assert bib(kb)["Roe1985"].get("doi") is None


def test_given_doi_overrules_the_file_name(kb, pdfs, library):  # noqa: F811
    paper = pdfs("Doe-2019-real.pdf", "Real Oxygen Catalysts\n")
    result = run("ingest", str(paper), "--bibtex", f"@{library}", "--keep-key",
                 "--doi", "10.1021/OTHER.2")
    assert cite_key(result) == "other2020"


def test_ambiguous_doi_is_reported(tmp_path):
    entry = "@article{%s, title={Same Paper Title}, doi={10.1/x}}\n"
    lib = BibLibrary(entry % "a" + entry % "b" + entry % "b", "lib.bib")
    text = "Same Paper Title doi:10.1/x"
    match = lib.match(tmp_path / "p.pdf", "pdf", text, doi="10.1/x")
    assert match.entry is None and "(a, b)" in match.why
    assert lib.match(tmp_path / "b.pdf", "pdf", text, doi="10.1/x").entry.key == "b"


def test_web_page_must_declare_the_doi(kb, tmp_path, library):  # noqa: F811
    page = "<html><head>{}<title>Real Oxygen Catalysts</title></head><body>10.1021/real.1</body></html>"
    lib = BibLibrary(library.read_text(), "library.bib")
    text = "Real Oxygen Catalysts 10.1021/real.1"
    path = tmp_path / "p.html"
    path.write_text(page.format(""))
    assert lib.match(path, "web", text).entry is None
    path.write_text(page.format('<meta name="citation_doi" content="10.1021/real.1">'))
    assert lib.match(path, "web", text).entry.key == "Doe-2019-real"


def test_inline_entries_are_not_a_library(kb, pdfs):  # noqa: F811
    paper = pdfs("a.pdf", "x")
    result = run("ingest", str(paper), "--bibtex", LIBRARY.strip(), ok=False)
    assert result.exit_code != 0
    assert "more than one BibTeX entry" in result.output


def test_one_entry_file_describes_one_source_but_is_looked_up_for_many(kb, pdfs, tmp_path):  # noqa: F811
    one = tmp_path / "one.bib"
    one.write_text("@article{Solo1, author={Solo, H.}, title={Lonely Entry Here}, year={2001}}")
    a, b = pdfs("a.pdf", "unrelated text"), pdfs("Solo1.pdf", "Lonely Entry Here")
    run("ingest", str(a), str(b), "--bibtex", f"@{one}", "--keep-key")
    assert bib(kb)["Solo1"].get("file").endswith("Solo1.pdf")
    c = pdfs("c.pdf", "also unrelated")
    assert cite_key(run("ingest", str(c), "--bibtex", f"@{one}")) == "solo2001"


def test_match_survives_a_rebuild(kb, pdfs, library):  # noqa: F811
    run("ingest", str(pdfs("Roe1985.pdf", "Scanned Platinum Surfaces")),
        "--bibtex", f"@{library}", "--keep-key")
    (kb / ".crucible/crucible.db").unlink()
    assert "Scanned Platinum Surfaces" in run("source", "Roe1985").output


# Macros ---------------------------------------------------------------------

def test_macros_are_written_out(kb, pdfs, library):  # noqa: F811
    run("ingest", str(pdfs("Roe1985.pdf", "Scanned Platinum Surfaces")),
        "--bibtex", f"@{library}", "--keep-key")
    assert bib(kb)["Roe1985"].get("journal") == "J. Am. Chem. Soc. (Washington)"


def test_macros_in_a_single_entry_file(kb, pdfs, tmp_path):  # noqa: F811
    one = tmp_path / "one.bib"
    one.write_text('@string{sci = "Science"}\n@article{k, title={T}, journal=sci, year=2001}')
    run("ingest", str(pdfs("a.pdf", "x")), "--bibtex", f"@{one}", "--keep-key")
    assert bib(kb)["k"].get("journal") == "Science"


@pytest.mark.parametrize("value, expected", [
    ("A", "{Alpha}"),
    ('a # " and " # b', "{Alpha and Beta}"),
    ("a # jan # b", "{Alpha} # jan # {Beta}"),
    ("jan", "jan"),
    ("2001", "2001"),
    ("{a}", "{a}"),
    ("empty", "{}"),
])
def test_expand_macros(value, expected):
    macros = bibtex.string_macros('@string{a = "Alpha"} @STRING(B = {Beta}) @string{empty = ""}'
                                  "@string{bad = undefined # a}")
    assert set(macros) == {"a", "b", "empty"}
    entry = "@misc{k, x = %s, y = {z}}"
    assert bibtex.expand_macros(entry % value, macros) == entry % expected


# Keys -----------------------------------------------------------------------

# Each expected key is what Emacs 30.2 gives: org-ref-title-case, then
# bibtex-generate-autokey with the settings in org-ref's README.
@pytest.mark.parametrize("author, year, title, key", [
    ("Soetaert, Karline", "1996",
     "A model of early diagenetic processes from the shelf to abyssal depths",
     "soetaert-1996-model-early"),
    ("Smith, Jane", "2024", "Deep Learning Methods", "smith-2024-deep-learn-method"),
    ("Smith, Jane", "2024", "Deep learning methods for catalysis", "smith-2024-deep-learn"),
    ("van der Berg, Jan", "2001", "On the origin of species", "berg-2001-origin-species"),
    ("Jan van der Berg", "2001", "The structure: a review of things", "berg-2001-struc"),
    (r"N{\o}rskov, Jens K.", "2004", "Origin of the Overpotential for Oxygen Reduction",
     "noerskov-2004-origin-overp"),
    (r'M{\"u}ller, K.', "1999", "{CO$_2$} reduction on {Cu}(111) surfaces",
     "mueller-1999-co-reduc"),
    ("John R. Kitchin", "2018", "Machine-learning in catalysis",
     "kitchin-2018-machin-learn-catal"),
    ("Smith-Jones, A.", "2012", "2D materials and their uses in energy storage",
     "smith-jones-2012-mater-their"),
    ("d'Alembert, Jean", "1750", "Traite de dynamique", "alembert-1750-trait-de-dynam"),
    ("Li, X.", "2020", "Beautiful aeiouaei queueing", "li-2020-beaut-aeiouaei-queuein"),
    (r"Garc{\'i}a, L.", "2011", "The of and", "garcia-2011"),
])
def test_org_ref_key_is_what_emacs_generates(author, year, title, key):
    assert generate_org_ref_key(title, [author], year) == key


def test_org_ref_key_without_parts():
    assert generate_org_ref_key("Deep learning", None, "2024") == "2024-deep-learn"
    assert generate_org_ref_key("Deep learning", ["Müller, A."], None) == "muller-nd-deep-learn"
    assert generate_org_ref_key("", None, None) == "unknownnd"


def configure(root, text):
    (root / ".crucible/config.toml").write_text(text)


def test_config_selects_org_ref_keys(kb, tmp_path):  # noqa: F811
    configure(kb, 'cite_key_format = "org-ref"\n')
    for name, expected in (("a", "smith-2024-deep-learn-method"),
                           ("b", "smith-2024-deep-learn-methoda")):
        (tmp_path / f"{name}.org").write_text(name)
        result = run("ingest", str(tmp_path / f"{name}.org"), "-t", "Deep Learning Methods",
                     "-a", "Smith, Jane", "--date", "2024")
        assert cite_key(result) == expected
    run("sync")
    assert len(bib_keys(kb)) == 2


@pytest.mark.parametrize("text, message", [
    ('cite_key_format = "orgref"', "use \"default\" or \"org-ref\""),
    ('citekey = "org-ref"', "Unknown setting"),
    ("cite_key_format = org-ref", "Cannot read"),
])
def test_bad_config_is_an_error(kb, tmp_path, text, message):  # noqa: F811
    configure(kb, text)
    (tmp_path / "a.org").write_text("a")
    result = run("ingest", str(tmp_path / "a.org"), ok=False)
    assert result.exit_code == 1
    assert message in result.output
    assert bib_keys(kb) == []
