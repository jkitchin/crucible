"""Commands migrate an older project database instead of failing on it.

An older crucible's database lacks tables newer code writes to (sync
crashed with "no such table: tag_hierarchy" on a v2 one), so opening the
project's database runs pending migrations.
"""

import sqlite3

import pytest
from click.testing import CliRunner

from crucible.cli import cli
from crucible.database import SCHEMA_VERSION

ARTICLE = """#+TITLE: Zeolites
#+FILETAGS: :concept:zeolite:

* Zeolites
:PROPERTIES:
:ARTICLE_TYPE: concept
:STATUS: draft
:CREATED: 2026-01-01
:END:

Zeolites crack hydrocarbons.
"""


@pytest.fixture
def project(tmp_path, registry, monkeypatch):
    root = tmp_path / "kb"
    root.mkdir()
    monkeypatch.chdir(root)
    assert CliRunner().invoke(cli, ["init", "--root", str(root)]).exit_code == 0
    (root / ".crucible" / "wiki" / "concepts" / "zeolites.org").write_text(ARTICLE)
    (root / ".crucible" / "taxonomy.org").write_text("#+TAGS: [ porous : zeolite ]\n")
    assert CliRunner().invoke(cli, ["sync"]).exit_code == 0
    return root


def downgrade(root, version):
    """Make the project database look as an older crucible left it."""
    c = sqlite3.connect(root / ".crucible" / "crucible.db")
    c.execute("DROP TABLE tag_hierarchy")
    if version < 3:
        c.execute("DROP TABLE article_fts_joined")
    c.execute("DELETE FROM schema_version")
    c.execute("INSERT INTO schema_version (version) VALUES (?)", (version,))
    c.commit()
    c.close()


def db_state(root):
    c = sqlite3.connect(root / ".crucible" / "crucible.db")
    try:
        version = c.execute("SELECT MAX(version) FROM schema_version").fetchone()[0]
        pairs = c.execute("SELECT parent, child FROM tag_hierarchy").fetchall()
        return version, pairs
    finally:
        c.close()


@pytest.mark.parametrize("version", [2, 3])
def test_sync_migrates_an_older_database(project, version):
    # A v3 database made before tag_hierarchy existed lacks it too.
    downgrade(project, version)
    r = CliRunner().invoke(cli, ["sync"])
    assert r.exit_code == 0, r.output
    assert f"Upgraded the database from schema v{version} to v{SCHEMA_VERSION}" in r.stderr
    assert db_state(project) == (SCHEMA_VERSION, [("porous", "zeolite")])
    # Once migrated, nothing more is said.
    r = CliRunner().invoke(cli, ["sync"])
    assert "Upgraded the database" not in r.stderr


def test_read_commands_migrate_too(project):
    downgrade(project, 2)
    r = CliRunner().invoke(cli, ["search", "zeolites", "--mode", "fts"])
    assert r.exit_code == 0, r.output
    assert "Zeolites" in r.stdout
    assert db_state(project)[0] == SCHEMA_VERSION
    # The taxonomy expands once the next sync fills the new table.
    assert CliRunner().invoke(cli, ["sync"]).exit_code == 0
    r = CliRunner().invoke(cli, ["search", "zeolites", "--tag", "porous"])
    assert "Zeolites" in r.stdout


def test_update_still_reports_the_migration(project):
    downgrade(project, 2)
    r = CliRunner().invoke(cli, ["update"])
    assert r.exit_code == 0, r.output
    assert f"Database: migrated v2 -> v{SCHEMA_VERSION}" in r.output


def test_current_database_is_left_alone(project):
    before = (project / ".crucible" / "crucible.db").stat().st_mtime_ns
    r = CliRunner().invoke(cli, ["stats"])
    assert r.exit_code == 0, r.output
    assert "Upgraded the database" not in r.stderr
    assert (project / ".crucible" / "crucible.db").stat().st_mtime_ns == before
