"""Cite keys as Emacs generates them with the settings org-ref recommends.

This follows `bibtex-generate-autokey` (bibtex.el) with the settings in
org-ref's README: a 4-digit year, "-" between all parts, and two title
words of about five letters, or three when the title has no more::

    soetaert-1996-model-early

The title is put in title case first, as org-ref does when it cleans an
entry, because bibtex.el skips title words that start in lower case. Keys
are ASCII, as crucible's own are, where Emacs would keep a literal "ü".
"""

from __future__ import annotations

import re

_TITLE_WORDS = 2
_TITLE_WORDS_STRETCH = 1
_TITLE_WORD_LENGTH = 5

# bibtex-autokey-transcriptions, applied in this order.
_TRANSCRIPTIONS = [
    ([r"\aa"], "a"),
    ([r"\AA"], "A"),
    (['"a', r'\"a', r"\ae"], "ae"),
    (['"A', r'\"A', r"\AE"], "Ae"),
    ([r"\i"], "i"),
    ([r"\j"], "j"),
    ([r"\l"], "l"),
    ([r"\L"], "L"),
    (['"o', r'\"o', r"\o", r"\oe"], "oe"),
    (['"O', r'\"O', r"\O", r"\OE"], "Oe"),
    (['"s', r'\"s', r"\3"], "ss"),
    (['"u', r'\"u'], "ue"),
    (['"U', r'\"U'], "Ue"),
    ([r"\-", r"\`", r"\'", r"\^", r"\~", r"\=", r"\.", r"\u", r"\v",
      r"\H", r"\t", r"\c", r"\d", r"\b"], ""),
    (["~"], " "),
]
_CHANGES = [
    (re.compile("|".join(re.escape(s) for s in sorted(old, key=len, reverse=True))), new)
    for old, new in _TRANSCRIPTIONS
] + [
    (re.compile(r"[ \t\n]*\\?[ \t\n]+"), " "),
    (re.compile(r"""[`'"{}#]"""), ""),
]

_TITLE_END = re.compile(r"[.!?:;]|--")
_WORD = re.compile(r"[^\W_]+")
_IGNORED = {"A", "An", "On", "The", "Ein", "Eine", "Der", "Die", "Das"}
# org-ref-lower-case-words
_LOWER_CASE = {"a", "an", "on", "and", "for", "the", "of", "in"}


def _transcribe(text: str) -> str:
    for pattern, new in _CHANGES:
        text = pattern.sub(new, text)
    return text


def _title_case(title: str) -> str:
    """The title as org-ref-title-case leaves it."""
    words = []
    for i, word in enumerate(title.split()):
        if word.count(".") > 1 or re.search(r"[${}()\\]", word):
            pass   # an abbreviation, LaTeX or a protected word
        elif i and word.lower() in _LOWER_CASE:
            word = word.lower()
        else:
            word = _WORD.sub(lambda m: m[0][0].upper() + m[0][1:].lower(), word)
        words.append(word)
    return " ".join(words)


def _abbreviate(word: str) -> str:
    """At least the first five letters, ending on a consonant or the word's end."""
    for i in range(_TITLE_WORD_LENGTH - 1, len(word)):
        if word[i].lower() not in "aeiou":
            return word[:i + 1]
    return word


def surname(name: str) -> str:
    """The part of an author's name that goes in the key, without "von" parts."""
    name = _transcribe(name)
    upper = r"[^\W\d_a-z]"
    if "," in name:
        last = name.split(",", 1)[0]
        for m in re.finditer(r"[^, ]", last):
            if m[0].isupper():
                return last[m.start():].split(" ")[0]
        return last.split(" ")[-1]
    m = re.search(rf"\b(?:[a-z][^ ]* +)+({upper}[^ ]*)", name)
    if m:
        return m[1]
    return name.split()[-1] if name.split() else ""


def title_words(title: str) -> list[str]:
    title = _TITLE_END.split(_transcribe(_title_case(title)), maxsplit=1)[0]
    words = _WORD.findall(title)
    limit = _TITLE_WORDS + _TITLE_WORDS_STRETCH
    kept: list[str] = []
    used = 0
    for used, word in enumerate(words, 1):
        if word[0].isupper() and word not in _IGNORED:
            kept.append(word)
            if len(kept) == limit:
                break
    # The extra word is used only when it finishes the title.
    if used < len(words):
        kept = kept[:_TITLE_WORDS]
    return [_abbreviate(w) for w in kept]
