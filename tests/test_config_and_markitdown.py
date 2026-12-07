"""Tests for ~/.crucible/crucible_config.yaml and markitdown PDF extraction."""

import json
import subprocess
import sys
import types
from types import SimpleNamespace

import pytest
import yaml
from click.testing import CliRunner

from crucible import config as config_module
from crucible import ingest as ingest_module
from crucible import registry as registry_module
from crucible.cli import cli
from crucible.database import CrucibleDB


def _write_config(registry, text: str) -> None:
    registry.mkdir(parents=True, exist_ok=True)
    (registry / "crucible_config.yaml").write_text(text, encoding="utf-8")


def _make_kb(path, monkeypatch):
    path.mkdir(parents=True, exist_ok=True)
    monkeypatch.chdir(path)
    monkeypatch.setattr(ingest_module, "fetch_bibtex_from_doi", lambda doi, timeout=10.0: None)
    r = CliRunner().invoke(cli, ["init", "--root", str(path)])
    assert r.exit_code == 0, r.output
    return path


class TestConfigCreationAndPreservation:
    def test_install_outside_project_creates_default_config(self, tmp_path, registry, monkeypatch):
        monkeypatch.chdir(tmp_path)
        cfg = registry / "crucible_config.yaml"
        assert not cfg.exists()

        r = CliRunner().invoke(cli, ["install"])
        assert r.exit_code == 0, r.output
        assert cfg.is_file()
        assert cfg.read_text(encoding="utf-8") == config_module.DEFAULT_CONFIG_YAML
        assert yaml.safe_load(cfg.read_text(encoding="utf-8")) == {
            "citekey": "default",
            "pdf2text_engine": "default",
        }
        assert config_module.load_config() == {
            "citekey": "default",
            "pdf2text_engine": "default",
            "use_external_bibfile_as_reference": None,
            "add_to_central_bibfile": None,
            "central_pdf_repo": None,
        }

    def test_init_install_and_update_create_and_preserve_config(self, tmp_path, registry, monkeypatch):
        kb = tmp_path / "kb"
        kb.mkdir()
        monkeypatch.chdir(kb)
        cfg = registry / "crucible_config.yaml"

        r_init = CliRunner().invoke(cli, ["init", "--root", str(kb)])
        assert r_init.exit_code == 0, r_init.output
        assert cfg.is_file()
        assert cfg.read_text(encoding="utf-8") == config_module.DEFAULT_CONFIG_YAML

        custom = 'citekey: "org-ref"\npdf2text_engine: "markitdown"\n'
        cfg.write_text(custom, encoding="utf-8")

        for cmd in (["install"], ["update"], ["init", "--root", str(kb)]):
            res = CliRunner().invoke(cli, cmd)
            assert res.exit_code == 0, res.output
            assert cfg.read_text(encoding="utf-8") == custom

    def test_fresh_register_creates_default_config_and_keeps_symlink(
        self, tmp_path, registry, monkeypatch
    ):
        monkeypatch.chdir(tmp_path)
        cfg = registry / "crucible_config.yaml"
        proj = tmp_path / "proj"
        proj.mkdir()
        assert not registry.exists()

        registry_module.register("proj", str(proj))
        assert cfg.is_file()
        assert cfg.read_text(encoding="utf-8") == config_module.DEFAULT_CONFIG_YAML

        # Deleting config later does not recreate it on subsequent registry writes,
        # and a symlinked config is never overwritten by install.
        cfg.unlink()
        registry_module.register("proj2", str(proj))
        assert not cfg.exists()

        target = tmp_path / "custom_config.yaml"
        target.write_text('citekey: "org-ref"\n', encoding="utf-8")
        cfg.symlink_to(target)
        res = CliRunner().invoke(cli, ["install"])
        assert res.exit_code == 0, res.output
        assert cfg.is_symlink()
        assert target.read_text(encoding="utf-8") == 'citekey: "org-ref"\n'


class TestConfigLoading:
    def test_missing_config_uses_defaults_without_creating_file(self, tmp_path, registry, monkeypatch, capsys):
        cfg = registry / "crucible_config.yaml"
        assert not cfg.exists()
        assert config_module.load_config() == {
            "citekey": "default",
            "pdf2text_engine": "default",
            "use_external_bibfile_as_reference": None,
            "add_to_central_bibfile": None,
            "central_pdf_repo": None,
        }
        assert not cfg.exists()
        assert capsys.readouterr().err == ""

        # Strict backwards compatibility: ingest works even if config file is missing.
        kb = _make_kb(tmp_path / "kb", monkeypatch)
        cfg.unlink(missing_ok=True)
        note = tmp_path / "note.md"
        note.write_text("# My Note\nContent\n", encoding="utf-8")
        r = CliRunner().invoke(cli, ["ingest", str(note), "-a", "Smith, Jane", "--date", "2024"])
        assert r.exit_code == 0, r.output
        assert "Cite key: smith2024" in r.output
        assert not cfg.exists()

    @pytest.mark.parametrize(
        "content,expected",
        [
            ("", {**config_module.DEFAULTS}),
            ("# only comments\n\n# more comments\n", {**config_module.DEFAULTS}),
            ('citekey: "org-ref"\n', {**config_module.DEFAULTS, "citekey": "org-ref"}),
            ("pdf2text_engine: markitdown\n", {**config_module.DEFAULTS, "pdf2text_engine": "markitdown"}),
            ("citekey:\npdf2text_engine: null\n", {**config_module.DEFAULTS}),
        ],
    )
    def test_partial_or_empty_config_uses_defaults_silently(self, registry, capsys, content, expected):
        _write_config(registry, content)
        assert config_module.load_config() == expected
        assert capsys.readouterr().err == ""

    @pytest.mark.parametrize(
        "content",
        [
            'citekey = "org-ref"\n',
            "citekey: [unclosed\n",
            "- just\n- a\n- list\n",
            'citekey: "bogus"\n',
            'pdf2text_engine: "pdftotext"\n',
            "citekey: 123\n",
        ],
    )
    def test_invalid_config_warns_and_falls_back_to_defaults(self, registry, capsys, content):
        _write_config(registry, content)
        assert config_module.load_config() == {
            "citekey": "default",
            "pdf2text_engine": "default",
            "use_external_bibfile_as_reference": None,
            "add_to_central_bibfile": None,
            "central_pdf_repo": None,
        }
        assert "Warning:" in capsys.readouterr().err

    def test_pure_python_yaml_fallback(self, registry, monkeypatch, capsys):
        monkeypatch.setitem(sys.modules, "yaml", None)

        _write_config(
            registry,
            "---\n"
            "# comment\n"
            "citekey: 'org-ref'  # inline comment\n"
            'pdf2text_engine: "markitdown"\n'
            "...\n",
        )
        assert config_module.load_config() == {
            **config_module.DEFAULTS,
            "citekey": "org-ref",
            "pdf2text_engine": "markitdown",
        }
        assert capsys.readouterr().err == ""

        # Plain scalar, quotes containing '#', single quote escaping, and null/~
        parsed = config_module._parse_simple_yaml(
            'a: "hello # world"\n'
            "b: 'it''s ok'\n"
            "c: plain-val  # trailing comment\n"
            "d: ~\n"
            "e: null\n"
        )
        assert parsed == {
            "a": "hello # world",
            "b": "it's ok",
            "c": "plain-val",
            "d": None,
            "e": None,
        }

        with pytest.raises(ValueError):
            config_module._parse_simple_yaml('citekey = "org-ref"\n')

        _write_config(registry, 'citekey = "org-ref"\n')
        assert config_module.load_config() == {
            "citekey": "default",
            "pdf2text_engine": "default",
            "use_external_bibfile_as_reference": None,
            "add_to_central_bibfile": None,
            "central_pdf_repo": None,
        }
        assert "Warning:" in capsys.readouterr().err


class TestMarkitdownExtraction:
    def test_markitdown_cli_extracts_markdown_to_md_sidecar_and_finds_doi(
        self, tmp_path, registry, monkeypatch
    ):
        kb = _make_kb(tmp_path / "kb", monkeypatch)
        _write_config(registry, 'citekey: "default"\npdf2text_engine: "markitdown"\n')

        calls = []
        monkeypatch.setattr(
            ingest_module.shutil,
            "which",
            lambda name: "/usr/local/bin/markitdown" if name == "markitdown" else None,
        )

        def fake_run(cmd, **kwargs):
            calls.append(cmd)
            return subprocess.CompletedProcess(
                cmd, 0,
                stdout="# Catalytic Findings\n\ndoi: 10.1234/md-test\n\n| A | B |\n|---|---|\n| 1 | 2 |\n",
                stderr="",
            )

        monkeypatch.setattr(ingest_module.subprocess, "run", fake_run)
        monkeypatch.setattr(
            ingest_module,
            "fetch_bibtex_from_doi",
            lambda doi, timeout=10.0: (
                "@article{fetched,\n"
                "  author = {Doe, Jane},\n"
                "  title = {Catalytic Findings},\n"
                "  year = {2025},\n"
                "  doi = {10.1234/md-test}\n"
                "}"
                if doi == "10.1234/md-test"
                else None
            ),
        )

        pdf = tmp_path / "catalysis.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        r = CliRunner().invoke(cli, ["ingest", str(pdf)])
        assert r.exit_code == 0, r.output
        assert calls == [["/usr/local/bin/markitdown", str(pdf.resolve())]]
        assert "Cite key: doe2025" in r.output

        pdfs_dir = kb / ".crucible/sources/external/pdfs"
        assert (pdfs_dir / "catalysis.pdf").is_file()
        assert (pdfs_dir / "catalysis.md").is_file()
        assert not (pdfs_dir / "catalysis.txt").exists()
        assert "# Catalytic Findings" in (pdfs_dir / "catalysis.md").read_text(encoding="utf-8")

        db = CrucibleDB(kb / ".crucible/crucible.db")
        try:
            src = db.get_source_by_path(".crucible/sources/external/pdfs/catalysis.pdf")
            meta = json.loads(src["metadata"])
            assert meta["text_ext"] == ".md"
            assert meta["text_hash"]
            assert meta["doi"] == "10.1234/md-test"
        finally:
            db.close()

    def test_markitdown_python_fallback_when_cli_missing(self, tmp_path, registry, monkeypatch):
        kb = _make_kb(tmp_path / "kb", monkeypatch)
        _write_config(registry, 'pdf2text_engine: "markitdown"\n')
        monkeypatch.setattr(ingest_module.shutil, "which", lambda name: None)

        fake_mod = types.ModuleType("markitdown")

        class FakeMarkItDown:
            def convert(self, path):
                return SimpleNamespace(text_content="# From Python API\n\nBody text.\n")

        fake_mod.MarkItDown = FakeMarkItDown
        monkeypatch.setitem(sys.modules, "markitdown", fake_mod)

        pdf = tmp_path / "pyapi.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        r = CliRunner().invoke(cli, ["ingest", str(pdf)])
        assert r.exit_code == 0, r.output

        pdfs_dir = kb / ".crucible/sources/external/pdfs"
        assert (pdfs_dir / "pyapi.md").read_text(encoding="utf-8") == "# From Python API\n\nBody text.\n"
        assert not (pdfs_dir / "pyapi.txt").exists()

    def test_markitdown_failure_or_missing_warns_without_pdftotext_fallback(
        self, tmp_path, registry, monkeypatch
    ):
        kb = _make_kb(tmp_path / "kb", monkeypatch)
        _write_config(registry, 'pdf2text_engine: "markitdown"\n')

        called = []
        monkeypatch.setattr(
            ingest_module,
            "_extract_pdf_default",
            lambda p: called.append(p) or "SHOULD NOT BE USED",
        )

        # Case 1: neither CLI nor Python module available
        monkeypatch.setattr(ingest_module.shutil, "which", lambda name: None)
        monkeypatch.setitem(sys.modules, "markitdown", None)
        pdf1 = tmp_path / "missing.pdf"
        pdf1.write_bytes(b"%PDF-1.4 missing\n")
        r1 = CliRunner().invoke(cli, ["ingest", str(pdf1)])
        assert r1.exit_code == 0, r1.output
        assert "markitdown is not installed" in r1.output
        assert "Warning: no text extracted" in r1.output
        assert called == []
        pdfs_dir = kb / ".crucible/sources/external/pdfs"
        assert not (pdfs_dir / "missing.md").exists()
        assert not (pdfs_dir / "missing.txt").exists()

        # Case 2: CLI exits non-zero
        monkeypatch.setattr(
            ingest_module.shutil,
            "which",
            lambda name: "/usr/local/bin/markitdown" if name == "markitdown" else None,
        )
        monkeypatch.setattr(
            ingest_module.subprocess,
            "run",
            lambda cmd, **kwargs: subprocess.CompletedProcess(cmd, 2, stdout="", stderr="boom\n"),
        )
        pdf2 = tmp_path / "broken.pdf"
        pdf2.write_bytes(b"%PDF-1.4 broken\n")
        r2 = CliRunner().invoke(cli, ["ingest", str(pdf2)])
        assert r2.exit_code == 0, r2.output
        assert "markitdown failed" in r2.output
        assert "Warning: no text extracted" in r2.output
        assert called == []
        assert not (pdfs_dir / "broken.md").exists()
        assert not (pdfs_dir / "broken.txt").exists()

    def test_default_engine_keeps_txt_sidecar_and_non_pdf_keeps_txt_under_markitdown(
        self, tmp_path, registry, monkeypatch
    ):
        kb = _make_kb(tmp_path / "kb", monkeypatch)

        # Default engine -> .txt sidecar
        monkeypatch.setattr(
            ingest_module.shutil,
            "which",
            lambda name: "/usr/bin/pdftotext" if name == "pdftotext" else None,
        )
        monkeypatch.setattr(
            ingest_module.subprocess,
            "run",
            lambda cmd, **kwargs: subprocess.CompletedProcess(cmd, 0, stdout="Plain pdf text\n", stderr=""),
        )
        pdf = tmp_path / "default_pdf.pdf"
        pdf.write_bytes(b"%PDF-1.4 def\n")
        r1 = CliRunner().invoke(cli, ["ingest", str(pdf)])
        assert r1.exit_code == 0, r1.output
        pdfs_dir = kb / ".crucible/sources/external/pdfs"
        assert (pdfs_dir / "default_pdf.txt").is_file()
        assert not (pdfs_dir / "default_pdf.md").exists()

        # Markitdown engine -> non-PDF sources still use .txt sidecar
        _write_config(registry, 'pdf2text_engine: "markitdown"\n')
        csv_file = tmp_path / "measurements.csv"
        csv_file.write_text("a,b\n1,2\n", encoding="utf-8")
        r2 = CliRunner().invoke(cli, ["ingest", str(csv_file)])
        assert r2.exit_code == 0, r2.output
        data_dir = kb / ".crucible/sources/data"
        assert (data_dir / "measurements.txt").is_file()
        assert not (data_dir / "measurements.md").exists()

    def test_shareable_pdf_md_sidecar_sync_and_collision_handling(
        self, tmp_path, registry, monkeypatch
    ):
        kb = _make_kb(tmp_path / "kb", monkeypatch)
        _write_config(registry, 'pdf2text_engine: "markitdown"\n')
        monkeypatch.setattr(ingest_module, "_extract_pdf_markitdown", lambda p: "# Extracted MD\n")

        # Shareable PDF creates <stem>.md sidecar; sync must not index it as a source.
        pdf = tmp_path / "shared_paper.pdf"
        pdf.write_bytes(b"%PDF-1.4 shared\n")
        r = CliRunner().invoke(cli, ["ingest", str(pdf), "--shareable"])
        assert r.exit_code == 0, r.output
        data_dir = kb / ".crucible/sources/data"
        assert (data_dir / "shared_paper.pdf").is_file()
        assert (data_dir / "shared_paper.md").is_file()

        # User's own .md beside a .csv (non-PDF) MUST still be indexed by sync.
        (data_dir / "notes.csv").write_text("x\n1\n", encoding="utf-8")
        (data_dir / "notes.md").write_text("# Independent Notes\n", encoding="utf-8")
        assert CliRunner().invoke(cli, ["sync"]).exit_code == 0

        db = CrucibleDB(kb / ".crucible/crucible.db")
        try:
            paths = {s["path"] for s in db.list_sources()}
            assert ".crucible/sources/data/shared_paper.pdf" in paths
            assert ".crucible/sources/data/shared_paper.md" not in paths
            assert ".crucible/sources/data/notes.csv" in paths
            assert ".crucible/sources/data/notes.md" in paths
        finally:
            db.close()

        # Ingesting notes.pdf --shareable avoids overwriting existing notes.md
        notes_pdf = tmp_path / "notes.pdf"
        notes_pdf.write_bytes(b"%PDF-1.4 notes\n")
        r_col1 = CliRunner().invoke(cli, ["ingest", str(notes_pdf), "--shareable"])
        assert r_col1.exit_code == 0, r_col1.output
        assert (data_dir / "notes_1.pdf").is_file()
        assert (data_dir / "notes_1.md").is_file()
        assert (data_dir / "notes.md").read_text(encoding="utf-8") == "# Independent Notes\n"

        # Ingesting shared_paper.md --shareable avoids colliding with shared_paper.pdf's .md sidecar
        sp_md = tmp_path / "shared_paper.md"
        sp_md.write_text("# Separate Markdown\n", encoding="utf-8")
        r_col2 = CliRunner().invoke(cli, ["ingest", str(sp_md), "--shareable"])
        assert r_col2.exit_code == 0, r_col2.output
        assert (data_dir / "shared_paper_1.md").is_file()
        assert (data_dir / "shared_paper.md").read_text(encoding="utf-8") == "# Extracted MD\n"

    def test_distill_and_delete_handle_md_sidecar_even_after_engine_switch(
        self, tmp_path, registry, monkeypatch
    ):
        kb = _make_kb(tmp_path / "kb", monkeypatch)
        _write_config(registry, 'pdf2text_engine: "markitdown"\n')
        monkeypatch.setattr(ingest_module, "_extract_pdf_markitdown", lambda p: "# Heading\n\nWords.\n")

        pdf1 = tmp_path / "one.pdf"
        pdf1.write_bytes(b"%PDF-1.4 one\n")
        assert CliRunner().invoke(cli, ["ingest", str(pdf1), "--shareable"]).exit_code == 0

        pdf2 = tmp_path / "two.pdf"
        pdf2.write_bytes(b"%PDF-1.4 two\n")
        assert CliRunner().invoke(cli, ["ingest", str(pdf2), "--shareable"]).exit_code == 0

        # Switch engine back to default after ingesting with markitdown
        _write_config(registry, 'pdf2text_engine: "default"\n')

        # distill --dry-run must still locate .md sidecar
        r_distill = CliRunner().invoke(cli, ["distill", "--all", "--dry-run"])
        assert r_distill.exit_code == 0, r_distill.output
        assert "one.md" in r_distill.output
        assert "two.md" in r_distill.output

        # delete --file removes matching .md sidecar
        r_del1 = CliRunner().invoke(cli, ["delete", ".crucible/sources/data/one.pdf", "--yes", "--file"])
        assert r_del1.exit_code == 0, r_del1.output
        data_dir = kb / ".crucible/sources/data"
        assert not (data_dir / "one.pdf").exists()
        assert not (data_dir / "one.md").exists()

        # User-edited .md sidecar is kept when hash mismatches
        (data_dir / "two.md").write_text("user edited markdown", encoding="utf-8")
        r_del2 = CliRunner().invoke(cli, ["delete", ".crucible/sources/data/two.pdf", "--yes", "--file"])
        assert r_del2.exit_code == 0, r_del2.output
        assert not (data_dir / "two.pdf").exists()
        assert (data_dir / "two.md").is_file()
        assert "Kept" in r_del2.output

    def test_merge_copies_and_renames_md_sidecars(self, tmp_path, registry, monkeypatch):
        src_kb = _make_kb(tmp_path / "src_kb", monkeypatch)
        _write_config(registry, 'pdf2text_engine: "markitdown"\n')
        monkeypatch.setattr(ingest_module, "_extract_pdf_markitdown", lambda p: "# Merged MD\n")

        pdf_a = tmp_path / "alpha.pdf"
        pdf_a.write_bytes(b"%PDF-1.4 alpha-src\n")
        assert CliRunner().invoke(cli, ["ingest", str(pdf_a), "--shareable", "-a", "Smith, J.", "--date", "2024"]).exit_code == 0

        pdf_b = tmp_path / "beta.pdf"
        pdf_b.write_bytes(b"%PDF-1.4 beta-src\n")
        assert CliRunner().invoke(cli, ["ingest", str(pdf_b), "--shareable", "-a", "Jones, A.", "--date", "2024"]).exit_code == 0

        dst_kb = _make_kb(tmp_path / "dst_kb", monkeypatch)
        # Put a colliding filename with different content and cite key at target
        beta_in = tmp_path / "other" / "beta.pdf"
        beta_in.parent.mkdir()
        beta_in.write_bytes(b"%PDF-1.4 beta-dst-different\n")
        assert CliRunner().invoke(cli, ["ingest", str(beta_in), "--shareable", "-a", "Other, B.", "--date", "2023"]).exit_code == 0

        # Switch engine to default before merge to prove merge handles .md regardless
        _write_config(registry, 'pdf2text_engine: "default"\n')
        r_merge = CliRunner().invoke(cli, ["merge", str(src_kb), "--yes"])
        assert r_merge.exit_code == 0, r_merge.output

        dst_data = dst_kb / ".crucible/sources/data"
        assert (dst_data / "alpha.pdf").is_file()
        assert (dst_data / "alpha.md").is_file()
        assert not (dst_data / "alpha.txt").exists()
        assert (dst_data / "beta.pdf").is_file()
        assert (dst_data / "beta_1.pdf").is_file()
        assert (dst_data / "beta_1.md").is_file()

    def test_delete_legacy_row_and_restore_with_md_sidecar(
        self, tmp_path, registry, monkeypatch
    ):
        kb = _make_kb(tmp_path / "kb", monkeypatch)
        _write_config(registry, 'pdf2text_engine: "markitdown"\n')
        monkeypatch.setattr(ingest_module, "_extract_pdf_markitdown", lambda p: "# Restored MD\n")
        monkeypatch.setattr(ingest_module, "_extract_pdf_default", lambda p: "default text\n")

        pdf = tmp_path / "legacy.pdf"
        pdf.write_bytes(b"%PDF-1.4 legacy\n")
        assert CliRunner().invoke(cli, ["ingest", str(pdf), "-t", "Legacy Paper"]).exit_code == 0

        # Simulate rebuilt DB row without text_hash and switched config
        _write_config(registry, 'pdf2text_engine: "default"\n')
        db = CrucibleDB(kb / ".crucible/crucible.db")
        try:
            db.conn.execute("UPDATE sources SET metadata = '{\"cite_key\": \"legacy2026\"}'")
            db.conn.commit()
        finally:
            db.close()

        # Re-ingesting a missing stored copy restores it and reuses existing .md sidecar
        stored_pdf = kb / ".crucible/sources/external/pdfs/legacy.pdf"
        stored_md = kb / ".crucible/sources/external/pdfs/legacy.md"
        stored_pdf.unlink()
        monkeypatch.setattr(ingest_module, "_extract_pdf_default", lambda p: "# Restored MD\n")
        r_res = CliRunner().invoke(cli, ["ingest", str(pdf)])
        assert r_res.exit_code == 0, r_res.output
        assert stored_pdf.is_file()
        assert stored_md.is_file()
        assert not (kb / ".crucible/sources/external/pdfs/legacy.txt").exists()

        # Clear metadata again so delete checks word-level fallback against markitdown
        db = CrucibleDB(kb / ".crucible/crucible.db")
        try:
            db.conn.execute("UPDATE sources SET metadata = '{\"cite_key\": \"legacy2026\"}'")
            db.conn.commit()
        finally:
            db.close()
        monkeypatch.setattr(ingest_module, "_extract_pdf_default", lambda p: "different default text\n")
        r_del = CliRunner().invoke(
            cli, ["delete", ".crucible/sources/external/pdfs/legacy.pdf", "--yes", "--file"]
        )
        assert r_del.exit_code == 0, r_del.output
        assert not stored_pdf.exists()
        assert not stored_md.exists()
