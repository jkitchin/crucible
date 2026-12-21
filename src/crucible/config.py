"""Project settings, read from .crucible/config.toml.

The file is optional and belongs in version control: it holds choices that
everyone who shares the wiki must make the same way, such as how cite keys
are generated.
"""

from __future__ import annotations

import tomllib
from pathlib import Path

CONFIG_FILE = Path(".crucible") / "config.toml"
CITE_KEY_FORMATS = ("default", "org-ref")


def cite_key_format(root: Path) -> str:
    """The project's `cite_key_format`: "default" (smith2024) or "org-ref".

    Raises ValueError, naming the file, when it cannot be read or holds a
    setting or value crucible does not know: a misspelled setting would
    otherwise do nothing without a word.
    """
    path = root / CONFIG_FILE
    try:
        settings = tomllib.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return CITE_KEY_FORMATS[0]
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as e:
        raise ValueError(f"Cannot read {CONFIG_FILE}: {e}")
    unknown = sorted(set(settings) - {"cite_key_format"})
    if unknown:
        raise ValueError(f"Unknown setting in {CONFIG_FILE}: {', '.join(unknown)} "
                         "(the only setting is cite_key_format)")
    value = settings.get("cite_key_format", CITE_KEY_FORMATS[0])
    if value not in CITE_KEY_FORMATS:
        raise ValueError(f"cite_key_format in {CONFIG_FILE} is {value!r}; use "
                         + " or ".join(f'"{f}"' for f in CITE_KEY_FORMATS))
    return value
