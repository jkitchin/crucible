"""PDF text extractors that write the text an agent distills from.

pdftotext is the default. Others (markitdown, docling, marker, mineru, or
any command) are run as programs, never imported, so crucible depends on
none of them: install the one you want. An extractor is named in the user
config (`pdf_extractor`) or with `crucible ingest --extractor`.

A command template is split as a shell would split it, but run without a
shell. {input} is replaced by the PDF's path. With {output}, the program is
given an empty folder to write into and the Markdown file it leaves there
is the text; without it, the text is what it prints.

Only the text sidecar comes from the extractor. The DOI and title checks
read pdftotext's text, since layout extractors drop the page headers and
footers where publishers print a paper's DOI.
"""

from __future__ import annotations

import shlex
import subprocess
import tempfile
from pathlib import Path

DEFAULT = "pdftotext"
DEFAULT_TIMEOUT = 600.0

BUILTIN = {
    "pdftotext": None,
    "markitdown": "markitdown {input}",
    "docling": "docling {input} --to md --output {output}",
    "marker": "marker_single {input} --output_format markdown --output_dir {output}",
    "mineru": "mineru -p {input} -o {output}",
}


class ExtractorError(Exception):
    """The extractor could not give the file's text."""


def is_default(spec: str | None) -> bool:
    return spec is None or spec == DEFAULT


def template(spec: str) -> list[str]:
    """The command template for spec, split into its arguments.

    Raises ValueError for a template crucible cannot run.
    """
    text = BUILTIN.get(spec, spec)
    if text is None:
        return []
    try:
        args = shlex.split(text)
    except ValueError as e:
        raise ValueError(f"Cannot read the extractor command {spec!r}: {e}")
    if not args:
        raise ValueError("The extractor command is empty")
    if not any("{input}" in a for a in args):
        names = ", ".join(BUILTIN)
        raise ValueError(f"Unknown extractor {spec!r}: use {names}, or a command "
                         "with {input} where the PDF's path goes")
    return args


def describe(spec: str | None) -> str:
    """How spec is shown to the user; raises ValueError when it cannot run."""
    if is_default(spec):
        return DEFAULT
    args = template(spec)
    return spec if spec in BUILTIN else " ".join(args)


def run(spec: str, path: Path, timeout: float | None = None) -> str:
    """The text the extractor spec gives for the PDF at path.

    Raises ExtractorError when the program is missing, fails, times out
    or gives no text.
    """
    args = template(spec)
    name = spec if spec in BUILTIN else args[0]
    with tempfile.TemporaryDirectory(prefix="crucible-extract-") as out:
        wants_output = any("{output}" in a for a in args)
        cmd = [a.replace("{input}", str(path)).replace("{output}", out) for a in args]
        try:
            result = subprocess.run(cmd, capture_output=True, text=True,
                                    timeout=timeout or DEFAULT_TIMEOUT,
                                    stdin=subprocess.DEVNULL)
        except FileNotFoundError:
            raise ExtractorError(f"{name}: {cmd[0]} is not installed (or not on PATH)")
        except subprocess.TimeoutExpired:
            raise ExtractorError(f"{name} took more than {timeout or DEFAULT_TIMEOUT:g} s "
                                 "(set extract_timeout in the user config)")
        except OSError as e:
            raise ExtractorError(f"{name}: cannot run {cmd[0]}: {e}")
        if result.returncode != 0:
            last = (result.stderr or result.stdout).strip().splitlines()[-1:] or [""]
            raise ExtractorError(f"{name} failed (exit {result.returncode}) {last[0]}".strip())
        if wants_output:
            text = _written_markdown(Path(out), path.stem, name)
        else:
            text = result.stdout
    if not text.strip():
        raise ExtractorError(f"{name} gave no text")
    return text


def _written_markdown(out: Path, stem: str, name: str) -> str:
    """The Markdown file an extractor wrote somewhere under out."""
    found = sorted(out.rglob("*.md"))
    if not found:
        raise ExtractorError(f"{name} wrote no Markdown file")
    named = [p for p in found if p.stem == stem] or found
    # Of several (marker, mineru nest a folder per file), the largest.
    best = max(named, key=lambda p: p.stat().st_size)
    return best.read_text(encoding="utf-8", errors="replace")
