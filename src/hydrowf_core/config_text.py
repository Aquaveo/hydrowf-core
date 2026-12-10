"""A config's value from the text a person uploads, JSON or YAML (design configs.md 6).

    load_config_text('{"a": 1}')            # {"a": 1}
    load_config_text("start: 2018-01-01")   # {"start": "2018-01-01"}: dates stay text

Configs are stored as JSON; YAML is only a way to write them. YAML is read as plain data, closer to YAML 1.2
than PyYAML's 1.1: one document, no anchors or aliases (a few lines of them can expand to gigabytes), dates
and times kept as strings, only true/false as booleans (yes/no/on/off are strings), and decimal numbers only
(no octal 010, no base-60 12:30). Whatever the syntax, the result is a JSON object within the registry's
bounds (entries.json_problem), or ConfigTextError says why not.
"""
from __future__ import annotations

import json
import math
import re

import yaml

from hydrowf_core.models.entries import MAX_CONFIG_BYTES, MAX_JSON_DEPTH, json_problem


class ConfigTextError(ValueError):
    """The text isn't a config's value: why, in a sentence a form can show."""


class _PlainLoader(yaml.SafeLoader):
    """SafeLoader with only YAML 1.2's plain scalars resolved, and no anchors or aliases."""
    yaml_implicit_resolvers: dict = {}        # start empty: add_implicit_resolver fills this class's own copy

    def compose_node(self, parent, index):
        event = self.peek_event()
        line = f"line {event.start_mark.line + 1}"
        if isinstance(event, yaml.AliasEvent) or getattr(event, "anchor", None):
            raise ConfigTextError(f"{line}: anchors and aliases (& and *) are not allowed")
        if getattr(event, "tag", None) not in (None, "!"):   # !!bool yes, !!int 0x1f, !!merge: plain data only
            raise ConfigTextError(f"{line}: tags ({event.tag}) are not allowed")
        return super().compose_node(parent, index)


for tag, pattern, first in (
        ("bool", r"^(?:true|True|TRUE|false|False|FALSE)$", "tTfF"),
        ("null", r"^(?:~|null|Null|NULL|)$", ["~", "n", "N", ""]),
        ("int", r"^[-+]?(?:0|[1-9][0-9]*)$", "-+0123456789"),
        ("float", r"^[-+]?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][-+]?[0-9]+)?$", "-+0123456789")):
    _PlainLoader.add_implicit_resolver(f"tag:yaml.org,2002:{tag}", re.compile(pattern), list(first))


def _refuse_constant(name: str):
    raise ConfigTextError(f"{name} is not a JSON number")


def _check_types(value: object) -> None:
    """Refuse what JSON can't hold: non-text keys, and anything but objects, lists, text, numbers, booleans and
    null (an explicit YAML tag like !!timestamp or !!binary gives one)."""
    stack = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            for key in item:
                if not isinstance(key, str):      # 0, null and false are keys too
                    raise ConfigTextError(f"key {key!r} is not text: quote it")
            stack.extend(item.values())
        elif isinstance(item, list):
            stack.extend(item)
        elif isinstance(item, float) and not math.isfinite(item):
            raise ConfigTextError(f"{item} is not a JSON number")
        elif item is not None and not isinstance(item, (str, int, float, bool)):
            raise ConfigTextError(f"{item!r} ({type(item).__name__}) is not JSON: quote it to keep it as text")


def load_config_text(text: str, syntax: str = "yaml") -> dict:
    """The config value `text` holds: `syntax` "json" or "yaml" (YAML also reads JSON). ConfigTextError when the
    text doesn't parse, holds anything JSON can't, isn't an object, or is too big."""
    try:
        return _load(text, syntax)
    except ConfigTextError:
        raise
    except RecursionError:                          # the parsers recurse before json_depth can count
        raise ConfigTextError(f"the config is more than {MAX_JSON_DEPTH} levels deep") from None
    except UnicodeError:                            # a lone surrogate: not text any file can hold
        raise ConfigTextError("the text isn't valid Unicode") from None
    except ValueError as err:                       # an integer of thousands of digits, among others
        raise ConfigTextError(f"the text can't be read: {str(err)[:100]}") from None


def _load(text: str, syntax: str) -> dict:
    if len(text.encode()) > MAX_CONFIG_BYTES:       # before parsing: the bound is on what is stored
        raise ConfigTextError(f"the text is over {MAX_CONFIG_BYTES} bytes")
    if syntax == "json":
        try:
            value = json.loads(text, parse_constant=_refuse_constant)
        except json.JSONDecodeError as err:
            raise ConfigTextError(f"line {err.lineno}: {err.msg}") from None
    elif syntax == "yaml":
        try:
            value = yaml.load(text, Loader=_PlainLoader)    # one document: a second one is a ComposerError
        except yaml.YAMLError as err:          # ReaderError (a control character) isn't a MarkedYAMLError
            mark = getattr(err, "problem_mark", None)
            line = f"line {mark.line + 1}: " if mark else ""
            raise ConfigTextError(f"{line}{getattr(err, 'problem', None) or getattr(err, 'context', None) or err}"
                                  [:200]) from None
    else:
        raise ConfigTextError(f"syntax {syntax!r}: json or yaml")
    if not isinstance(value, dict):
        raise ConfigTextError("a config is an object (keys and values), not "
                              f"{'nothing' if value is None else type(value).__name__}")
    _check_types(value)
    if problem := json_problem(value, MAX_CONFIG_BYTES):
        raise ConfigTextError(f"the config is {problem}")
    return value
