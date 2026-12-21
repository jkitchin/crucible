# Crucible: LLM-Compiled Knowledge Base

## Overview

Crucible is a personal knowledge base where primary sources are ingested and
distilled by an LLM into a structured, interlinked org-mode wiki. The wiki is
the LLM's domain; humans rarely edit it directly.

## Directory Layout

A crucible project keeps everything in `.crucible/` at its root:

- `.crucible/sources/` - Primary source documents, organized by shareability:
  - `external/` - Copyrighted material (PDFs, web articles). Gitignored.
    - `pdfs/` - Academic papers, reports
    - `web/` - Web clippings
  - `notebooks/` - Your own ELN entries. NOT gitignored.
  - `data/` - Your own experimental data. NOT gitignored.
- `.crucible/wiki/` - Distilled org-mode articles. Shareable. Organized by type:
  - `concepts/` - Concept articles (one topic per file)
  - `summaries/` - Per-source summaries
  - `comparisons/` - Cross-source comparison articles
  - `methods/` - Methodology articles
  - `index.org` - Auto-maintained master index
- `.crucible/crucible.db` - Wiki graph database (SQLite). Tracks sources, articles,
  concepts, and links between them. Regenerable from wiki content.
- `.crucible/references.bib` - Bibliography of ingested sources. Each entry's
  `file` field names the stored source file, which is how a rebuilt
  database ties cite keys back to sources.
- `.crucible/config.toml` - Optional project settings, committed
  (`cite_key_format = "org-ref"` changes how ingest generates cite keys).

`~/.crucible/registry.json` is the global registry of crucibles, so the home
directory cannot itself be a project.

This repository holds the CLI (`src/crucible/`, entry point `crucible.cli:cli`),
the agent skill (`skills/crucible/`), docs (`docs/`) and tests (`tests/`, run
with `pytest`). Tests must point `HOME` and the registry at a temporary
directory: `crucible init` runs `install`, which writes `~/.claude/`.

## Conventions

### Org-Mode Articles

All wiki articles use org-mode format with scimax conventions:

- Use `#+TITLE:` for the article title
- Use `#+FILETAGS:` for categorization (include article type as a tag)
- Use a properties drawer on the top heading with:
  - `:ARTICLE_TYPE:` - concept, summary, comparison, or method
  - `:SOURCE_KEYS:` - space-separated cite keys of primary sources (the keys
    in `references.bib`; a file with no bib entry is keyed by its `<stem>`,
    or `<stem>-<ext>` (then `-2`, `-3`, ...) when the stem is already a key;
    `crucible source <file>` prints it)
  - `:STATUS:` - draft, reviewed, or verified
  - `:CREATED:` - ISO date
  - `:MODIFIED:` - ISO date of the last substantive edit; update it on every edit
- Use org-ref citations: `cite:key`, `citep:key`, `citet:key`
- Use `[[file:path][description]]` links for cross-references between articles
- Write in narrative prose, not bulleted lists (unless content demands enumeration)

### Ingest Workflow

Ingestion is a two-step process:
1. **Plan**: Read the source, propose articles to create/update, identify concepts
   and cross-links. Present plan for user approval.
2. **Write**: Execute the approved plan, producing org-mode articles.

### Sync After Writing

The database, MANIFEST.md and index.org are not updated automatically when
wiki files are created or modified. You must run `crucible sync` after writing
or editing any wiki articles; it updates the database and regenerates
`wiki/MANIFEST.md` and `wiki/index.org`. Without this, the database will be
stale and MANIFEST.md will show incorrect counts (e.g. 0 articles even when
article files exist on disk). Always sync before running `crucible search`,
`crucible stats`, `crucible lint` or `crucible suggest`.

### Search

The wiki graph database supports:
- Full-text keyword search (FTS5)
- Structured queries (backlinks, concept lookup, source provenance)
- Semantic and hybrid search over embeddings (`crucible embed`, then
  `crucible search --mode semantic|hybrid`; needs ollama)

### Principles

- Never commit contents of `sources/external/` to version control
- Notebook entries and data in `sources/notebooks/` and `sources/data/` are shareable
- The database is always regenerable from the wiki files
- Articles should cite their sources and link to related concepts
- The LLM maintains the wiki; manual edits are the exception

### Concurrency Limitations

Crucible includes basic protections for concurrent access (SQLite WAL mode with
busy_timeout, file locking on references.bib, atomic file writes, transactional
sync), but it is **not designed for heavy concurrent writing**. Be aware of:

- **Same-article edits**: Two agents editing the same `.org` file simultaneously
  will clobber each other. Assign each agent to distinct articles to avoid this.
- **Sync during edits**: `crucible sync` skips files whose mtime changes during
  the scan, but rapid concurrent edits may still cause stale metadata. Re-run
  sync after edits settle.
- **Dropbox and network filesystems**: SQLite over Dropbox can produce
  "conflicted copy" files. Avoid running crucible from multiple machines
  against the same Dropbox-synced database simultaneously.
- **Embedding API**: Multiple concurrent `crucible embed` calls will avoid
  duplicate DB writes but may make redundant API calls to the embedding service.
