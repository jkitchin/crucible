"""Several --bibtex libraries (#67) and the user's config file (#68)."""

import pytest

from crucible import config
from test_bib_library import bib, configure, library, pdfs  # noqa: F401
from test_data_loss_ingest import bib_keys, cite_key, kb, run  # noqa: F401

GROUP = r"""
@article{group-2001-zeol, author={Zed, Zoe}, title={Zeolite Diffusion Study},
  year={2001}, doi={10.1021/zeo.3}}

@article{group-copy, author={Doe, Jane}, title={Real Oxygen Catalysts},
  year={2019}, doi={10.1021/real.1}, note={the group's copy}}
"""


@pytest.fixture
def group(tmp_path):
    path = tmp_path / "group.bib"
    path.write_text(GROUP)
    return path


@pytest.fixture
def user_config(tmp_path, monkeypatch):
    """Write the user's config file, found through $XDG_CONFIG_HOME."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    path = tmp_path / "xdg" / "crucible" / "config.toml"
    path.parent.mkdir(parents=True)

    def write(text):
        path.write_text(text)
        return path
    return write


# Several libraries ----------------------------------------------------------

def test_libraries_are_searched_in_order(kb, pdfs, library, group, tmp_path):  # noqa: F811
    pdfs("real.pdf", "Real Oxygen Catalysts\ndoi:10.1021/real.1\n")
    pdfs("zeo.pdf", "Zeolite Diffusion Study\ndoi:10.1021/zeo.3\n")
    pdfs("none.pdf", "Nothing anywhere\n")
    result = run("ingest", str(tmp_path / "papers/*.pdf"),
                 "--bibtex", f"@{library}", "--bibtex", f"@{group}", "--keep-key")
    entries = bib(kb)
    # Both libraries have real.1: the first one given wins.
    assert "Doe-2019-real" in entries and "group-copy" not in entries
    assert "group-2001-zeol" in entries
    assert "matched Doe-2019-real in library.bib" in result.output
    assert "matched group-2001-zeol in group.bib" in result.output
    assert "none.pdf: no entry matches" in result.output


def test_a_single_source_is_looked_up_in_several_libraries(kb, pdfs, library, group):  # noqa: F811
    paper = pdfs("zeo.pdf", "Zeolite Diffusion Study\ndoi:10.1021/zeo.3\n")
    result = run("ingest", str(paper), "--bibtex", f"@{library}", "--bibtex", f"@{group}")
    assert cite_key(result) == "zed2001"


def test_several_bibtex_must_be_files(kb, pdfs, library):  # noqa: F811
    paper = pdfs("a.pdf", "A\n")
    result = run("ingest", str(paper), "--bibtex", f"@{library}",
                 "--bibtex", "@article{x, title={X}}", ok=False)
    assert result.exit_code == 2
    assert "must each be a file of entries" in result.output


def test_a_missing_library_is_an_error(kb, pdfs, library, tmp_path):  # noqa: F811
    paper = pdfs("a.pdf", "A\n")
    result = run("ingest", str(paper), "--bibtex", f"@{library}",
                 "--bibtex", f"@{tmp_path / 'gone.bib'}", ok=False)
    assert "BibTeX file not found" in result.output
    assert bib_keys(kb) == []


# The user's config ----------------------------------------------------------

def test_user_config_path(tmp_path, monkeypatch):
    home = tmp_path / "home"
    assert config.user_config_path() == home / ".config/crucible/config.toml"
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "x"))
    assert config.user_config_path() == tmp_path / "x/crucible/config.toml"
    monkeypatch.setenv("CRUCIBLE_CONFIG", str(tmp_path / "mine.toml"))
    assert config.user_config_path() == tmp_path / "mine.toml"


def test_user_libraries_are_used_without_bibtex(kb, pdfs, library, group, user_config):  # noqa: F811
    user_config(f'libraries = ["{library}", "{group}"]\n')
    paper = pdfs("zeo.pdf", "Zeolite Diffusion Study\ndoi:10.1021/zeo.3\n")
    result = run("ingest", str(paper), "--keep-key")
    assert cite_key(result) == "group-2001-zeol"
    assert "Matched: group-2001-zeol in group.bib" in result.output


def test_bibtex_and_no_libraries_replace_the_user_libraries(kb, pdfs, library, group,  # noqa: F811
                                                            user_config):
    user_config(f'libraries = "{group}"\n')
    zeo = pdfs("zeo.pdf", "Zeolite Diffusion Study\ndoi:10.1021/zeo.3\n")
    result = run("ingest", str(zeo), "--bibtex", f"@{library}", "--keep-key")
    assert "group-2001-zeol" not in bib_keys(kb)
    assert "no entry matches" in result.output

    other = pdfs("zeo2.pdf", "Zeolite Diffusion Study, again\n")
    result = run("ingest", str(other), "--no-libraries")
    assert "matched" not in result.output and "no entry matches" not in result.output


def test_keep_key_needs_a_library(kb, pdfs):  # noqa: F811
    result = run("ingest", str(pdfs("a.pdf", "A\n")), "--keep-key", ok=False)
    assert "--keep-key needs --bibtex" in result.output


def test_user_cite_key_format_applies_unless_the_project_sets_one(kb, tmp_path,  # noqa: F811
                                                                  user_config):
    user_config('cite_key_format = "org-ref"\n')
    (tmp_path / "a.org").write_text("a")
    result = run("ingest", str(tmp_path / "a.org"), "-t", "Deep Learning Methods",
                 "-a", "Smith, Jane", "--date", "2024")
    assert cite_key(result) == "smith-2024-deep-learn-method"

    configure(kb, 'cite_key_format = "default"\n')
    (tmp_path / "b.org").write_text("b")
    result = run("ingest", str(tmp_path / "b.org"), "-t", "Deep Learning Methods",
                 "-a", "Smith, Jane", "--date", "2024")
    assert cite_key(result) == "smith2024"


def test_user_cite_key_format_applies_when_the_library_has_no_entry(
        kb, pdfs, library, user_config):  # noqa: F811
    user_config(f'cite_key_format = "org-ref"\nlibraries = ["{library}"]\n')
    paper = pdfs("x.pdf", "Catalysis On Platinum\n")
    result = run("ingest", str(paper), "--keep-key", "-a", "Smith, Alice",
                 "--date", "2023", "-t", "Catalysis On Platinum")
    assert "no entry matches" in result.output
    assert cite_key(result) == "smith-2023-catal-platin"


@pytest.mark.parametrize("text, message", [
    ('citekey = "org-ref"', "Unknown setting"),
    ('cite_key_format = "orgref"', "use \"default\" or \"org-ref\""),
    ("libraries = [1]", "must be a path or a list of paths"),
    ('agent = ""', "must be a non-empty string"),
    ("agent = ", "Cannot read"),
])
def test_bad_user_config_is_an_error(kb, tmp_path, user_config, text, message):  # noqa: F811
    path = user_config(text + "\n")
    (tmp_path / "a.org").write_text("a")
    result = run("ingest", str(tmp_path / "a.org"), ok=False)
    assert result.exit_code == 1
    assert message in result.output and str(path) in result.output
    assert bib_keys(kb) == []


def test_project_config_does_not_take_user_settings(kb, tmp_path):  # noqa: F811
    configure(kb, 'libraries = ["x.bib"]\n')
    (tmp_path / "a.org").write_text("a")
    result = run("ingest", str(tmp_path / "a.org"), ok=False)
    assert "Unknown setting in .crucible/config.toml: libraries" in result.output


def test_user_agent_is_the_default(kb, tmp_path, user_config, monkeypatch):  # noqa: F811
    user_config('agent = "my-agent --task {prompt}"\n')
    (tmp_path / "a.org").write_text("a")
    run("ingest", str(tmp_path / "a.org"), "-t", "A note")
    result = run("distill", "--all", "--dry-run")
    assert "my-agent" in result.output
    result = run("distill", "--all", "--dry-run", "--agent", "codex")
    assert "my-agent" not in result.output
    monkeypatch.setenv("CRUCIBLE_AGENT", "gemini")
    result = run("distill", "--all", "--dry-run")
    assert "my-agent" not in result.output
