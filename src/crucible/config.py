"""User configuration management for Crucible.

Reads optional user settings from ``~/.crucible/crucible_config.yaml``.
Missing configuration files or unset keys fall back to default values so
behaviour remains strictly backwards compatible.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

from crucible import registry as registry_module

CONFIG_FILENAME = "crucible_config.yaml"

DEFAULTS: dict[str, str] = {
    "citekey": "default",
    "pdf2text_engine": "default",
}

VALID_VALUES: dict[str, frozenset[str]] = {
    "citekey": frozenset({"default", "org-ref"}),
    "pdf2text_engine": frozenset({"default", "markitdown"}),
}

DEFAULT_CONFIG_YAML = """\
# set the citekey format
citekey: "default"  # or 'org-ref'

# set text extraction engine
pdf2text_engine: "default"  # or 'markitdown'
"""

_KEY_LINE_RE = re.compile(r"^([A-Za-z0-9_-]+)[ \t]*:(?:[ \t]+(.*)|[ \t]*)$")
_DOUBLE_ESCAPES = {
    '"': '"',
    "\\": "\\",
    "n": "\n",
    "t": "\t",
    "r": "\r",
}


def config_path() -> Path:
    """Return the path to the global Crucible YAML config file."""
    return registry_module.REGISTRY_DIR / CONFIG_FILENAME


def _parse_quoted_scalar(val: str, quote: str, lineno: int) -> str:
    """Parse a single- or double-quoted YAML scalar on a single line."""
    chars: list[str] = []
    i = 1
    n = len(val)
    while i < n:
        ch = val[i]
        if quote == '"' and ch == "\\":
            if i + 1 >= n:
                raise ValueError(f"unterminated escape on line {lineno}")
            nxt = val[i + 1]
            if nxt not in _DOUBLE_ESCAPES:
                raise ValueError(f"unsupported escape '\\{nxt}' on line {lineno}")
            chars.append(_DOUBLE_ESCAPES[nxt])
            i += 2
            continue
        if ch == quote:
            if quote == "'" and i + 1 < n and val[i + 1] == "'":
                chars.append("'")
                i += 2
                continue
            rest = val[i + 1 :]
            if rest and not (rest[0] in (" ", "\t") and rest.lstrip().startswith("#")):
                raise ValueError(f"unexpected trailing content on line {lineno}")
            return "".join(chars)
        chars.append(ch)
        i += 1
    raise ValueError(f"unterminated quoted string on line {lineno}")


def _parse_simple_yaml(text: str) -> dict[str, str | None] | None:
    """Parse a flat YAML key-value mapping without requiring PyYAML."""
    if text.startswith("\ufeff"):
        text = text[1:]

    result: dict[str, str | None] = {}
    for lineno, line in enumerate(text.splitlines(), 1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or stripped in ("---", "..."):
            continue
        m = _KEY_LINE_RE.match(line)
        if not m:
            raise ValueError(f"invalid YAML syntax on line {lineno}: {line!r}")

        key = m.group(1)
        raw = m.group(2)
        if raw is None:
            result[key] = None
            continue
        val = raw.strip()
        if not val or val.startswith("#"):
            result[key] = None
        elif val[0] in ('"', "'"):
            result[key] = _parse_quoted_scalar(val, val[0], lineno)
        else:
            plain = re.split(r"[ \t]+#", val, maxsplit=1)[0].strip()
            if plain in ("", "null", "Null", "NULL", "~"):
                result[key] = None
            else:
                result[key] = plain

    return result or None


def _parse_yaml(text: str) -> object:
    """Parse YAML using PyYAML when available, else the built-in flat parser."""
    try:
        import yaml
    except ImportError:
        return _parse_simple_yaml(text)
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError as e:
        raise ValueError(str(e)) from e


def ensure_default_config(warn=None) -> Path | None:
    """Create the default config file if it does not already exist.

    Never overwrites an existing file or symlink. Returns the created Path,
    or None if the file already existed or could not be written.
    """
    path = config_path()
    try:
        if path.exists() or path.is_symlink():
            return None
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "x", encoding="utf-8") as f:
            f.write(DEFAULT_CONFIG_YAML)
        return path
    except FileExistsError:
        return None
    except OSError as e:
        msg = f"Warning: could not write default config {path} ({e})."
        if warn is not None:
            warn(msg)
        else:
            print(msg, file=sys.stderr)
        return None


def load_config() -> dict[str, str]:
    """Load configuration from crucible_config.yaml, falling back to defaults."""
    cfg = dict(DEFAULTS)
    path = config_path()
    try:
        if not path.exists():
            return cfg
        text = path.read_text(encoding="utf-8")
        data = _parse_yaml(text)
    except (OSError, ValueError) as e:
        print(
            f"Warning: could not read {path} ({e}); using default configuration.",
            file=sys.stderr,
        )
        return cfg

    if data is None:
        return cfg
    if not isinstance(data, dict):
        print(
            f"Warning: {path} must be a YAML mapping; using default configuration.",
            file=sys.stderr,
        )
        return cfg

    for key, allowed in VALID_VALUES.items():
        if key not in data or data[key] is None:
            continue
        raw_val = data[key]
        if isinstance(raw_val, str):
            norm = raw_val.strip().lower()
            if norm in allowed:
                cfg[key] = norm
            else:
                expected = ", ".join(sorted(allowed))
                print(
                    f"Warning: invalid {key} {raw_val!r} in {path} "
                    f"(expected one of: {expected}); using {DEFAULTS[key]!r}.",
                    file=sys.stderr,
                )
        else:
            print(
                f"Warning: invalid {key} {raw_val!r} in {path} "
                f"(expected a string); using {DEFAULTS[key]!r}.",
                file=sys.stderr,
            )

    return cfg


def citekey_format() -> str:
    """Return the configured citekey format ('default' or 'org-ref')."""
    return load_config()["citekey"]


def pdf2text_engine() -> str:
    """Return the configured PDF text extraction engine ('default' or 'markitdown')."""
    return load_config()["pdf2text_engine"]
