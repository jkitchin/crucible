"""Tests for generate_cite_key default, crucible_config.yaml citekey, and multi-entry --bibtex lookup."""

import json

import pytest
from click.testing import CliRunner

from crucible import bibtex as bibtex_mod
from crucible import ingest as ingest_module
from crucible.cli import cli
from crucible.database import CrucibleDB
from crucible.ingest import generate_cite_key


@pytest.fixture
def kb(tmp_path, monkeypatch):
    """An initialized crucible with offline DOI lookup by default."""
    root = tmp_path / "kb"
    root.mkdir()
    monkeypatch.chdir(root)
    monkeypatch.setattr(ingest_module, "fetch_bibtex_from_doi", lambda doi, timeout=10.0: None)
    result = CliRunner().invoke(cli, ["init", "--root", str(root)])
    assert result.exit_code == 0, result.output
    return root


def _run(*args, ok=True):
    result = CliRunner().invoke(cli, list(args))
    if ok:
        assert result.exit_code == 0, result.output
    return result


def _cite_key(result):
    return next(
        line.split(":", 1)[1].strip()
        for line in result.output.splitlines()
        if "Cite key:" in line
    )


def _set_citekey(registry, value):
    registry.mkdir(parents=True, exist_ok=True)
    (registry / "crucible_config.yaml").write_text(
        f'citekey: "{value}"\n', encoding="utf-8"
    )


class TestDefaultCiteKey:
    def test_default_when_config_missing(self, registry):
        (registry / "crucible_config.yaml").unlink(missing_ok=True)
        assert generate_cite_key("Deep Learning Methods", ["Smith, Jane"], "2024") == "smith2024"

    def test_default_when_config_default(self, registry):
        _set_citekey(registry, "default")
        assert generate_cite_key("Deep Learning Methods", ["Smith, Jane"], "2024") == "smith2024"

    def test_env_var_org_ref_key_format_is_ignored(self, registry, monkeypatch):
        monkeypatch.setenv("ORG_REF_KEY_FORMAT", "1")
        (registry / "crucible_config.yaml").unlink(missing_ok=True)
        assert generate_cite_key("Deep Learning Methods", ["Smith, Jane"], "2024") == "smith2024"
        _set_citekey(registry, "default")
        assert generate_cite_key("Deep Learning Methods", ["Smith, Jane"], "2024") == "smith2024"


class TestOrgRefCiteKey:
    @pytest.fixture(autouse=True)
    def _enable_org_ref(self, registry):
        _set_citekey(registry, "org-ref")

    def test_soetaert_example(self):
        assert (
            generate_cite_key(
                "A model of early diagenetic processes from the shelf to abyssal depths",
                ["Soetaert, Karline"],
                "1996",
            )
            == "soetaert-1996-model-early"
        )

    def test_basic_last_first_and_stretch(self):
        # 3 qualifying words fits within titlewords (2) + stretch (1) = 3
        # 'Methods': index 4 is 'o' (vowel) -> extends to consonant 'd' ('method')
        assert (
            generate_cite_key("Deep Learning Methods", ["Smith, Jane"], "2024")
            == "smith-2024-deep-learn-method"
        )

    def test_more_than_stretch_takes_only_two_titlewords(self):
        # 4 qualifying words exceeds 2 + 1, so only the first 2 are kept
        assert (
            generate_cite_key(
                "Attention Is All You Need", ["Vaswani, Ashish"], "2017"
            )
            == "vaswani-2017-atten-is"
        )

    def test_sentence_case_title_uses_org_ref_title_case(self):
        # org-ref-title-case keeps 'for' lowercase (filtered by [^A-Z].*)
        # and capitalizes 'learning' and 'catalysis' -> 3 words fit within stretch
        assert (
            generate_cite_key(
                "Deep learning for catalysis", ["Jane Smith"], "2024"
            )
            == "smith-2024-deep-learn-catal"
        )

    def test_title_terminator_truncates_subtitle(self):
        # Everything after ':' is ignored, leaving 2 words ('Quantum', 'Chemistry')
        assert (
            generate_cite_key(
                "Quantum Chemistry: A Comprehensive Review of Modern Methods",
                ["Doe, John"],
                "2023",
            )
            == "doe-2023-quant-chemis"
        )

    def test_ignored_leading_articles(self):
        # 'The' is in bibtex-autokey-titleword-ignore; 'of' is kept lowercase by org-ref-title-case
        # 'Origin' -> 'origin' (index 4 is 'i'), 'Species' -> 'species' (indices 4-5 are 'i','e')
        assert (
            generate_cite_key(
                "The Origin of Species", ["Charles Darwin"], "1859"
            )
            == "darwin-1859-origin-species"
        )

    def test_consonant_boundary_abbreviation(self):
        # len=5: 'Chemistry' -> index 4 is 'i' (vowel), next consonant 's' -> 'chemis'
        # 'Electrocatalysis' -> index 4 is 't' (consonant) -> 'elect'
        assert (
            generate_cite_key(
                "Electrocatalysis Chemistry", ["Nørskov, Jens"], "2020"
            )
            == "norskov-2020-elect-chemis"
        )

    def test_von_particle_and_latex_accents(self):
        assert (
            generate_cite_key(
                r"\"Uber Catalysis", ["Ludwig van Beethoven"], "1824"
            )
            == "beethoven-1824-ueber-catal"
        )

    def test_oe_ligature_transcriptions(self):
        assert (
            generate_cite_key(
                r"C{\oe}ur Study", ["Author, A"], "2024"
            )
            == "author-2024-coeur-study"
        )
        assert (
            generate_cite_key(
                r"{\OE}uvre Study", ["Author, A"], "2024"
            )
            == "author-2024-oeuvr-study"
        )

    def test_missing_author_or_year_or_title(self):
        assert generate_cite_key("Deep Learning", None, "2024") == "deep2024"
        assert generate_cite_key("Deep Learning", ["Smith, Jane"], None) == "smithnd"
        assert (
            generate_cite_key("Soetaert 1996 Model Early", None, "2026-12-06")
            == "soetaert2026"
        )
        assert generate_cite_key("", ["Smith, Jane"], "2024-05-01") == "smith-2024"
        assert generate_cite_key("", None, None) == "unknownnd"


class TestMultiEntryBibtexLookup:
    LIBRARY = (
        "@article{soetaert-1996-model-early,\n"
        "  author = {Soetaert, Karline and Herman, Peter MJ and Middelburg, Jack J},\n"
        "  title = {A model of early diagenetic processes from the shelf to abyssal depths},\n"
        "  journal = {Geochimica et Cosmochimica Acta},\n"
        "  year = {1996},\n"
        "  doi = {10.1016/0016-7037(96)00013-0}\n"
        "}\n\n"
        "@article{OtherPaper2020,\n"
        "  author = {Doe, Jane},\n"
        "  title = {Quantum Chemistry Methods},\n"
        "  journal = {Journal of Testing},\n"
        "  year = {2020},\n"
        "  note = {Curated note}\n"
        "}\n"
    )

    def test_stem_match_org_ref_on_and_off(self, kb, registry, tmp_path, monkeypatch):
        lib = tmp_path / "library.bib"
        lib.write_text(self.LIBRARY)
        pdf = tmp_path / "soetaert-1996-model-early.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        monkeypatch.setattr(ingest_module, "extract_text", lambda p: "dummy text")

        _set_citekey(registry, "org-ref")
        r = _run("ingest", str(pdf), "--bibtex", f"@{lib}")
        assert _cite_key(r) == "soetaert-1996-model-early"
        bib = (kb / ".crucible/references.bib").read_text()
        entries = bibtex_mod.entries(bib)
        assert len(entries) == 1
        assert entries[0].get("journal") == "Geochimica et Cosmochimica Acta"
        assert "Soetaert, Karline" in entries[0].get("author", "")

        # With citekey set back to default, matching still works and uses default key
        kb2 = tmp_path / "kb2"
        kb2.mkdir()
        monkeypatch.chdir(kb2)
        assert CliRunner().invoke(cli, ["init", "--root", str(kb2)]).exit_code == 0
        _set_citekey(registry, "default")
        r2 = _run("ingest", str(pdf), "--bibtex", f"@{lib}")
        assert _cite_key(r2) == "soetaert1996"
        entries2 = bibtex_mod.entries((kb2 / ".crucible/references.bib").read_text())
        assert entries2[0].get("journal") == "Geochimica et Cosmochimica Acta"

    def test_computed_org_ref_key_match_when_bib_key_differs(self, kb, registry, tmp_path, monkeypatch):
        lib = tmp_path / "library.bib"
        lib.write_text(self.LIBRARY)
        # Entry in library.bib has key OtherPaper2020, while computed org-ref key is
        # doe-2020-quant-chemis-method
        pdf = tmp_path / "doe-2020-quant-chemis-method.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        monkeypatch.setattr(ingest_module, "extract_text", lambda p: "dummy text")
        _set_citekey(registry, "org-ref")

        r = _run("ingest", str(pdf), "--bibtex", f"@{lib}")
        assert _cite_key(r) == "doe-2020-quant-chemis-method"
        entries = bibtex_mod.entries((kb / ".crucible/references.bib").read_text())
        assert entries[0].get("note") == "Curated note"
        assert entries[0].get("journal") == "Journal of Testing"

    def test_match_by_explicit_and_text_doi_and_reject_unrelated_doi(self, kb, registry, tmp_path, monkeypatch):
        lib = tmp_path / "library.bib"
        lib.write_text(self.LIBRARY)
        _set_citekey(registry, "org-ref")

        # 1. Explicit --doi matches library entry even with non-key filename
        pdf1 = tmp_path / "scan001.pdf"
        pdf1.write_bytes(b"%PDF-1.4 scan001\n")
        monkeypatch.setattr(ingest_module, "extract_text", lambda p: "plain text")
        r1 = _run(
            "ingest", str(pdf1),
            "--doi", "https://doi.org/10.1016/0016-7037(96)00013-0",
            "--bibtex", f"@{lib}",
        )
        assert _cite_key(r1) == "soetaert-1996-model-early"

        # 2. Text-extracted DOI with title on first page matches library entry
        pdf2 = tmp_path / "scan002.pdf"
        pdf2.write_bytes(b"%PDF-1.4 scan002\n")
        monkeypatch.setattr(
            ingest_module, "extract_text",
            lambda p: (
                "A model of early diagenetic processes from the shelf to abyssal depths\n"
                "doi: 10.1016/0016-7037(96)00013-0\n"
            ),
        )
        r2 = _run("ingest", str(pdf2), "--bibtex", f"@{lib}")
        assert _cite_key(r2) == "soetaert-1996-model-earlya"

        # 3. Unrelated/cited DOI in text is rejected and does NOT attach wrong metadata
        pdf3 = tmp_path / "notes_about_something_else.pdf"
        pdf3.write_bytes(b"%PDF-1.4 notes003\n")
        monkeypatch.setattr(
            ingest_module, "extract_text",
            lambda p: "Unrelated commentary citing 10.1016/0016-7037(96)00013-0 in passing.",
        )
        r3 = _run("ingest", str(pdf3), "--bibtex", f"@{lib}")
        assert "Ignored DOI 10.1016/0016-7037(96)00013-0" in r3.output
        assert "No matching entry found in --bibtex" in r3.output
        assert _cite_key(r3).startswith("notes")

    def test_stage2_doi_org_fetch_matches_library_entry_without_doi(self, kb, registry, tmp_path, monkeypatch):
        lib = tmp_path / "library.bib"
        lib.write_text(self.LIBRARY)
        _set_citekey(registry, "org-ref")

        # Simulate doi.org returning a minimal entry for OtherPaper2020 (which has no doi in library.bib)
        monkeypatch.setattr(
            ingest_module,
            "fetch_bibtex_from_doi",
            lambda doi, timeout=10.0: (
                "@article{fetched, author={Doe, Jane}, title={Quantum Chemistry Methods}, year={2020}}"
                if doi == "10.9999/qcm"
                else None
            ),
        )
        pdf = tmp_path / "arbitrary_filename.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        monkeypatch.setattr(
            ingest_module, "extract_text",
            lambda p: "Quantum Chemistry Methods\ndoi: 10.9999/qcm\n",
        )
        r = _run("ingest", str(pdf), "--bibtex", f"@{lib}")
        assert _cite_key(r) == "doe-2020-quant-chemis-method"
        entries = bibtex_mod.entries((kb / ".crucible/references.bib").read_text())
        assert entries[0].get("note") == "Curated note"

    def test_unmatched_file_warns_and_falls_back_to_default(self, kb, registry, tmp_path, monkeypatch):
        lib = tmp_path / "library.bib"
        lib.write_text(self.LIBRARY)
        _set_citekey(registry, "org-ref")

        pdf = tmp_path / "mystery-paper.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        monkeypatch.setattr(ingest_module, "extract_text", lambda p: "no doi here")
        r = _run("ingest", str(pdf), "--bibtex", f"@{lib}")
        assert "No matching entry found in --bibtex" in r.output
        key = _cite_key(r)
        assert key.startswith("mystery")
        assert "-" not in key

    def test_batch_glob_ingest_with_multi_entry_bibtex(self, kb, registry, tmp_path, monkeypatch):
        lib = tmp_path / "library.bib"
        lib.write_text(self.LIBRARY)
        papers = tmp_path / "papers"
        papers.mkdir()
        (papers / "soetaert-1996-model-early.pdf").write_bytes(b"%PDF-1.4 soetaert\n")
        (papers / "unmatched-notes.pdf").write_bytes(b"%PDF-1.4 unmatched\n")
        monkeypatch.setattr(ingest_module, "extract_text", lambda p: "plain text")
        _set_citekey(registry, "org-ref")

        r = _run("ingest", str(papers / "*.pdf"), "--bibtex", f"@{lib}")
        assert "Ingesting 2 files..." in r.output
        assert "No matching entry found in --bibtex for unmatched-notes.pdf" in r.output
        keys = bibtex_mod.keys((kb / ".crucible/references.bib").read_text())
        assert "soetaert-1996-model-early" in keys
        assert any(k.startswith("unmatched") and "-" not in k for k in keys)

    def test_oe_ligature_computed_key_library_match(self, kb, registry, tmp_path, monkeypatch):
        lib = tmp_path / "library.bib"
        lib.write_text(
            "@article{some_other_key,\n"
            "  author = {Lefevre, Luc},\n"
            "  title = {C{\\oe}ur Mechanics},\n"
            "  journal = {Journal of Mechanics},\n"
            "  year = {2021},\n"
            "  note = {OE matched}\n"
            "}\n\n"
            + self.LIBRARY
        )
        pdf = tmp_path / "lefevre-2021-coeur-mechan.pdf"
        pdf.write_bytes(b"%PDF-1.4 coeur\n")
        monkeypatch.setattr(ingest_module, "extract_text", lambda p: "plain text")
        _set_citekey(registry, "org-ref")

        r = _run("ingest", str(pdf), "--bibtex", f"@{lib}")
        assert _cite_key(r) == "lefevre-2021-coeur-mechan"
        entries = bibtex_mod.entries((kb / ".crucible/references.bib").read_text())
        assert entries[0].get("note") == "OE matched"

    def test_string_macros_expanded_in_library_and_references_bib(self, kb, registry, tmp_path, monkeypatch):
        lib = tmp_path / "library.bib"
        lib.write_text(
            '@string{first_author = "Smith, Alice"}\n'
            '@string{acs = "Am. Chem. Soc."}\n'
            '@string{jacs = "J. " # acs}\n'
            "@article{macro_key,\n"
            "  author = first_author,\n"
            "  title = {Catalytic Macro Study},\n"
            "  journal = jacs,\n"
            "  year = {2022}\n"
            "}\n\n"
            + self.LIBRARY
        )
        pdf = tmp_path / "smith-2022-catal-macro-study.pdf"
        pdf.write_bytes(b"%PDF-1.4 macro\n")
        monkeypatch.setattr(ingest_module, "extract_text", lambda p: "plain text")
        _set_citekey(registry, "org-ref")

        r = _run("ingest", str(pdf), "--bibtex", f"@{lib}")
        assert _cite_key(r) == "smith-2022-catal-macro-study"
        bib_text = (kb / ".crucible/references.bib").read_text()
        entries = bibtex_mod.entries(bib_text)
        assert entries[0].get("journal") == "J. Am. Chem. Soc."
        assert entries[0].get("author") == "Smith, Alice"
        assert "journal = jacs" not in bib_text

    def test_org_ref_key_collision_rejects_conflicting_doi_or_title(self, kb, registry, tmp_path, monkeypatch):
        # Both titles compute smith-2024-deep-learn
        _set_citekey(registry, "org-ref")
        monkeypatch.setattr(
            ingest_module,
            "fetch_bibtex_from_doi",
            lambda doi, timeout=10.0: (
                "@article{fetched,\n"
                "  author = {Smith, Jane},\n"
                "  title = {Deep Learning Chemistry Methods},\n"
                "  journal = {Chem Journal},\n"
                "  year = {2024},\n"
                "  doi = {10.1234/chem}\n"
                "}"
                if doi == "10.1234/chem"
                else None
            ),
        )

        # Case A: library entry has conflicting DOI 10.1234/bio
        lib_with_doi = tmp_path / "lib_doi.bib"
        lib_with_doi.write_text(
            "@article{smith-2024-deep-learn,\n"
            "  author = {Smith, Jane},\n"
            "  title = {Deep Learning Biology Methods},\n"
            "  journal = {Bio Journal},\n"
            "  year = {2024},\n"
            "  doi = {10.1234/bio}\n"
            "}\n\n"
            + self.LIBRARY
        )
        pdf1 = tmp_path / "chem_paper1.pdf"
        pdf1.write_bytes(b"%PDF-1.4 chem1\n")
        monkeypatch.setattr(
            ingest_module, "extract_text",
            lambda p: "Deep Learning Chemistry Methods\ndoi: 10.1234/chem\n",
        )
        r1 = _run("ingest", str(pdf1), "--bibtex", f"@{lib_with_doi}")
        assert _cite_key(r1) == "smith-2024-deep-learn"
        e1 = bibtex_mod.entries((kb / ".crucible/references.bib").read_text())[0]
        assert e1.get("title") == "Deep Learning Chemistry Methods"
        assert e1.get("doi") == "10.1234/chem"

        # Case B: library entry has NO DOI field -> still rejected by title conflict
        kb2 = tmp_path / "kb2"
        kb2.mkdir()
        monkeypatch.chdir(kb2)
        assert CliRunner().invoke(cli, ["init", "--root", str(kb2)]).exit_code == 0
        lib_no_doi = tmp_path / "lib_nodoi.bib"
        lib_no_doi.write_text(
            "@article{smith-2024-deep-learn,\n"
            "  author = {Smith, Jane},\n"
            "  title = {Deep Learning Biology Methods},\n"
            "  journal = {Bio Journal},\n"
            "  year = {2024}\n"
            "}\n\n"
            + self.LIBRARY
        )
        r2 = _run("ingest", str(pdf1), "--bibtex", f"@{lib_no_doi}")
        e2 = bibtex_mod.entries((kb2 / ".crucible/references.bib").read_text())[0]
        assert e2.get("title") == "Deep Learning Chemistry Methods"
        assert e2.get("doi") == "10.1234/chem"

        # Case C: Stage 1a stem match rejected when explicit --doi conflicts
        kb3 = tmp_path / "kb3"
        kb3.mkdir()
        monkeypatch.chdir(kb3)
        assert CliRunner().invoke(cli, ["init", "--root", str(kb3)]).exit_code == 0
        pdf_stem = tmp_path / "smith-2024-deep-learn.pdf"
        pdf_stem.write_bytes(b"%PDF-1.4 chem-stem\n")
        r3 = _run("ingest", str(pdf_stem), "--doi", "10.1234/chem", "--bibtex", f"@{lib_with_doi}")
        assert _cite_key(r3) == "smith-2024-deep-learn"
        e3 = bibtex_mod.entries((kb3 / ".crucible/references.bib").read_text())[0]
        assert e3.get("title") == "Deep Learning Chemistry Methods"
        assert e3.get("doi") == "10.1234/chem"

    def test_key_matched_entry_discards_unverified_text_doi_but_keeps_own_and_explicit_doi(
        self, kb, registry, tmp_path, monkeypatch
    ):
        lib = tmp_path / "library.bib"
        lib.write_text(self.LIBRARY)
        _set_citekey(registry, "org-ref")

        # 1. Key-matched DOI-less entry whose PDF text cites another paper's DOI
        pdf_cited = tmp_path / "OtherPaper2020.pdf"
        pdf_cited.write_bytes(b"%PDF-1.4 otherpaper-cited\n")
        monkeypatch.setattr(
            ingest_module, "extract_text",
            lambda p: "Quantum Chemistry Methods\nSee doi: 10.1016/0016-7037(96)00013-0 for comparison.\n",
        )
        r1 = _run("ingest", str(pdf_cited), "--bibtex", f"@{lib}")
        assert _cite_key(r1) == "doe-2020-quant-chemis-method"
        e1 = bibtex_mod.entries((kb / ".crucible/references.bib").read_text())[0]
        assert e1.get("title") == "Quantum Chemistry Methods"
        assert e1.get("note") == "Curated note"
        assert e1.get("doi") is None

        db = CrucibleDB(kb / ".crucible/crucible.db")
        try:
            src1 = next(s for s in db.list_sources() if s["title"] == "Quantum Chemistry Methods")
            meta1 = json.loads(src1["metadata"] or "{}")
            assert "doi" not in meta1
        finally:
            db.close()

        # 2. Key-matched library entry WITH its own DOI keeps its own DOI, not text DOI
        pdf_own = tmp_path / "soetaert-1996-model-early.pdf"
        pdf_own.write_bytes(b"%PDF-1.4 soetaert-own-doi\n")
        monkeypatch.setattr(
            ingest_module, "extract_text",
            lambda p: "Cites unrelated doi: 10.9999/unrelated\n",
        )
        _run("ingest", str(pdf_own), "--bibtex", f"@{lib}")
        entries = bibtex_mod.entries((kb / ".crucible/references.bib").read_text())
        soetaert_entry = next(e for e in entries if e.key == "soetaert-1996-model-early")
        assert soetaert_entry.get("doi") == "10.1016/0016-7037(96)00013-0"

        db = CrucibleDB(kb / ".crucible/crucible.db")
        try:
            src2 = next(
                s for s in db.list_sources()
                if json.loads(s["metadata"] or "{}").get("cite_key") == "soetaert-1996-model-early"
            )
            meta2 = json.loads(src2["metadata"] or "{}")
            assert meta2.get("doi") == "10.1016/0016-7037(96)00013-0"
        finally:
            db.close()

        # 3. Key-matched DOI-less entry with explicit --doi keeps the explicit DOI
        kb2 = tmp_path / "kb2"
        kb2.mkdir()
        monkeypatch.chdir(kb2)
        assert CliRunner().invoke(cli, ["init", "--root", str(kb2)]).exit_code == 0
        pdf_explicit = tmp_path / "OtherPaper2020.pdf"
        _run("ingest", str(pdf_explicit), "--doi", "10.5555/explicit", "--bibtex", f"@{lib}")
        e3 = bibtex_mod.entries((kb2 / ".crucible/references.bib").read_text())[0]
        assert e3.get("title") == "Quantum Chemistry Methods"
        assert e3.get("doi") == "10.5555/explicit"
        db2 = CrucibleDB(kb2 / ".crucible/crucible.db")
        try:
            src3 = db2.list_sources()[0]
            assert json.loads(src3["metadata"] or "{}").get("doi") == "10.5555/explicit"
        finally:
            db2.close()
