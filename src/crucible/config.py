"""Settings, read from .crucible/config.toml and the user's config file.

The project file is optional and belongs in version control: it holds
choices that everyone who shares the wiki must make the same way, such as
how cite keys are generated.

The user file (~/.config/crucible/config.toml, or $XDG_CONFIG_HOME/crucible/
config.toml, or the path in $CRUCIBLE_CONFIG) holds one person's defaults
for every project: the libraries to look sources up in, the agent to
distill with, the program that extracts a PDF's text (and how long it may
take), and the cite key format for projects that do not set one.
A project's own setting always wins over the user's.
"""

from __future__ import annotations

import os
import tomllib
from pathlib import Path

CONFIG_FILE = Path(".crucible") / "config.toml"
CITE_KEY_FORMATS = ("default", "org-ref")

PROJECT_SETTINGS = ("cite_key_format",)
USER_SETTINGS = ("cite_key_format", "libraries", "agent", "pdf_extractor",
                 "extract_timeout")


def user_config_path() -> Path:
    """Where the user's config file is, whether or not it exists."""
    explicit = os.environ.get("CRUCIBLE_CONFIG")
    if explicit:
        return Path(explicit).expanduser()
    base = os.environ.get("XDG_CONFIG_HOME") or str(Path.home() / ".config")
    return Path(base).expanduser() / "crucible" / "config.toml"


def _read(path: Path, shown: str, allowed: tuple[str, ...]) -> dict:
    """The settings in the TOML file at path ({} when it does not exist).

    Raises ValueError, naming the file, when it cannot be read or holds a
    setting or value crucible does not know: a misspelled setting would
    otherwise do nothing without a word.
    """
    try:
        settings = tomllib.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as e:
        raise ValueError(f"Cannot read {shown}: {e}")
    unknown = sorted(set(settings) - set(allowed))
    if unknown:
        raise ValueError(f"Unknown setting in {shown}: {', '.join(unknown)} "
                         f"(the settings are {', '.join(allowed)})")
    value = settings.get("cite_key_format")
    if value is not None and value not in CITE_KEY_FORMATS:
        raise ValueError(f"cite_key_format in {shown} is {value!r}; use "
                         + " or ".join(f'"{f}"' for f in CITE_KEY_FORMATS))
    return settings


def project_settings(root: Path) -> dict:
    return _read(root / CONFIG_FILE, str(CONFIG_FILE), PROJECT_SETTINGS)


def user_settings() -> dict:
    """The user's settings, checked; {} when there is no user config file."""
    path = user_config_path()
    settings = _read(path, str(path), USER_SETTINGS)
    libraries = settings.get("libraries")
    if libraries is not None:
        if isinstance(libraries, str):
            libraries = [libraries]
        if not (isinstance(libraries, list)
                and all(isinstance(p, str) and p for p in libraries)):
            raise ValueError(f"libraries in {path} must be a path or a list of "
                             "paths to .bib files")
        settings["libraries"] = [Path(p).expanduser() for p in libraries]
    agent = settings.get("agent")
    if agent is not None and not (isinstance(agent, str) and agent.strip()):
        raise ValueError(f"agent in {path} must be a non-empty string")
    extractor = settings.get("pdf_extractor")
    if extractor is not None:
        from crucible import extractors
        if not isinstance(extractor, str):
            raise ValueError(f"pdf_extractor in {path} must be a string")
        try:
            extractors.describe(extractor)
        except ValueError as e:
            raise ValueError(f"pdf_extractor in {path}: {e}")
    timeout = settings.get("extract_timeout")
    if timeout is not None and (isinstance(timeout, bool)
                                or not isinstance(timeout, (int, float)) or timeout <= 0):
        raise ValueError(f"extract_timeout in {path} must be a number of seconds")
    return settings


def cite_key_format(root: Path) -> str:
    """The `cite_key_format` to use: "default" (smith2024) or "org-ref".

    The project's setting, else the user's, else "default". Raises
    ValueError when either file is malformed.
    """
    project = project_settings(root)
    if "cite_key_format" in project:
        return project["cite_key_format"]
    return user_settings().get("cite_key_format", CITE_KEY_FORMATS[0])


def default_agent() -> str:
    """The agent to distill with when neither --agent nor $CRUCIBLE_AGENT names one."""
    return user_settings().get("agent", "claude")
