"""Finding a source's entry in a bibliography the user already has.

`crucible ingest *.pdf --bibtex @library.bib` looks each file up in the
library by DOI, then by a PDF's file name being an entry's key. With several
libraries (--bibtex repeated, or `libraries` in the user's config) they are
searched in the order given and the first that has the source's entry wins.
A library is only read, never written.

A wrong match files a source as another paper, so every match made from the
file alone is checked: the entry's title must be printed near the start of
the text (or, for a web page, its citation metadata must name the DOI).
"""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass
from pathlib import Path

from crucible import bibtex
from crucible.ingest import (
    _norm_doi, _page_declares_doi, _title_on_first_page, extract_doi_from_text,
    may_carry_own_doi,
)


@dataclass
class Match:
    entry: bibtex.Entry | None
    why: str   # what matched, or why nothing did
    library: str = ""   # the name of the library the entry is from


def _fold(key: str) -> str:
    return unicodedata.normalize("NFC", key).casefold()


class BibLibrary:
    def __init__(self, text: str, name: str):
        self.name = name
        self.malformed = len(bibtex.scan(text)[1])
        self._by_key: dict[str, list[bibtex.Entry]] = {}
        self._by_doi: dict[str, list[bibtex.Entry]] = {}
        seen: set[str] = set()
        for entry in bibtex.expanded_entries(text):
            if entry.text in seen:   # the same entry twice is not ambiguous
                continue
            seen.add(entry.text)
            self._by_key.setdefault(_fold(entry.key), []).append(entry)
            doi = _norm_doi(entry.get("doi"))
            if doi:
                self._by_doi.setdefault(doi, []).append(entry)

    def _with_key(self, key: str) -> list[bibtex.Entry]:
        """Entries whose key is `key`, or is when case is ignored."""
        found = self._by_key.get(_fold(key), [])
        return [e for e in found if e.key == key] or found

    def match(self, path: Path, source_type: str, text: str,
              doi: str | None = None, key: str | None = None) -> Match:
        """The entry for the file at `path`, whose extracted text is `text`.

        `doi` and `key` are what the user gave for the file, and are taken
        at their word; a key that no entry has is just the key to use.
        """
        found = self._match(path, source_type, text, doi=doi, key=key)
        found.library = self.name
        return found

    def _match(self, path: Path, source_type: str, text: str,
               doi: str | None = None, key: str | None = None) -> Match:
        if key is not None:
            chosen = [e for e in self._with_key(key) if e.key == key]
            if len(chosen) == 1:
                return Match(chosen[0], "--key")
            if chosen:
                return Match(None, f"{len(chosen)} entries have the key {key}")

        named = self._with_key(path.stem) if path.suffix.lower() == ".pdf" else []
        why = "no entry matches its DOI or file name"

        own_doi = doi or (extract_doi_from_text(text)
                          if may_carry_own_doi(source_type, path) else None)
        if own_doi:
            found = self._by_doi.get(_norm_doi(own_doi), [])
            if len(found) > 1:
                found = [e for e in found if any(e is n for n in named)] or found
            if len(found) > 1:
                keys = ", ".join(e.key for e in found)
                return Match(None, f"several entries have the DOI {own_doi} ({keys})")
            if found:
                entry = found[0]
                if doi or self._is_own_doi(entry, own_doi, path, text):
                    return Match(entry, f"DOI {own_doi}")
                why = (f"its text has the DOI of {entry.key}, but may only cite it: "
                       "nothing near its start gives that entry's title")

        if doi:
            # An entry with another DOI is not this paper, whatever its key.
            named = [e for e in named
                     if _norm_doi(e.get("doi")) in ("", _norm_doi(doi))]
        if len(named) > 1:
            return Match(None, f"several entries have the key {path.stem}")
        if named:
            entry = named[0]
            if not text.strip():
                return Match(entry, "file name (it has no text to check the title against)")
            if _title_on_first_page(entry.get("title") or "", text):
                return Match(entry, "file name")
            why = (f"its name is the key of {entry.key}, but that entry's title is not "
                   f"near its start (if it is that paper, ingest it with --key {entry.key})")
        return Match(None, why)

    @staticmethod
    def _is_own_doi(entry: bibtex.Entry, doi: str, path: Path, text: str) -> bool:
        if path.suffix.lower() == ".pdf":
            return _title_on_first_page(entry.get("title") or "", text)
        return _page_declares_doi(path, doi)


class LibrarySet:
    """Several libraries, searched in order: the first with an entry wins."""

    def __init__(self, libraries: list[BibLibrary]):
        self.libraries = libraries
        self.name = ", ".join(lib.name for lib in libraries)

    @property
    def malformed(self) -> int:
        return sum(lib.malformed for lib in self.libraries)

    def match(self, path: Path, source_type: str, text: str,
              doi: str | None = None, key: str | None = None) -> Match:
        misses: list[Match] = []
        for lib in self.libraries:
            found = lib.match(path, source_type, text, doi=doi, key=key)
            if found.entry is not None:
                return found
            misses.append(found)
        if len(misses) == 1:
            return misses[0]
        # The same reason from every library is said once.
        reasons = {m.why for m in misses}
        if len(reasons) == 1:
            return Match(None, misses[0].why)
        return Match(None, "; ".join(f"{m.library}: {m.why}" for m in misses))
