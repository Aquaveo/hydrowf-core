import time
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from hydrowf_core.models import ENTRIES, Tool
from hydrowf_core.models.entries import fill, value_problem

FIXTURE = ENTRIES.validate_python(yaml.safe_load((Path(__file__).parent / "fixtures" / "entries.yaml").read_text()))
TOOLS = {x.id: x for x in FIXTURE if isinstance(x, Tool)}

TOOL = {"kind": "tool", "id": "hydrowf/t", "version": "0.1.0", "title": "t", "image": "busybox:1.36"}

DIGEST = "@sha256:" + "a" * 64


@pytest.mark.parametrize("image, ok", [
    ("busybox:1.36", True),
    ("ghcr.io/aquaveo/ngiab-run" + DIGEST, True),
    ("localhost:5001/ngen-owp-only" + DIGEST, True),    # a local registry: its port is no tag
    ("localhost:5001/ngen-owp-only:0.1.1", True),
    ("localhost:5001/ngen-owp-only", False),            # not pinned
    ("localhost:5001/a:5002/b", False),                 # a port only right after the registry
    ("localhost:5001/", False),
    ("busybox:1.36" + DIGEST, False),                   # a tag or a digest, not both
    ("localhost:5001", True),                           # as Docker reads it: image localhost, tag 5001
    ("a_b:5001/x:1", False),                            # a registry host is letters, digits, . and -
    ("busybox", False),
    ("a:b:c", False),
    ("busy box:1", False),
])
def test_an_image_is_pinned_and_its_registry_may_have_a_port(image, ok):
    if ok:
        assert Tool.model_validate({**TOOL, "image": image}).image == image
    else:
        with pytest.raises(ValidationError, match="image"):
            Tool.model_validate({**TOOL, "image": image})


def param(name, type_="string", **extra):
    return {"name": name, "type": type_, **extra}


def values(tool, **given):
    """What a runtime passes to argv: defaults, then the given inputs, then workdir and cpu."""
    return {**{p.name: p.default for p in tool.inputs}, "workdir": tool.workdir, "cpu": tool.cpu, **given}


@pytest.mark.parametrize("bad, message", [
    ({**TOOL, "args": ["{nope}"]}, r"\{nope\} is not an input"),
    ({**TOOL, "env": {"A": "{nope}"}}, r"env A .*\{nope\} is not an input"),
    ({**TOOL, "inputs": [param("m", optional=True)], "args": ["{m}"]}, "is optional; put it in a group with when: m"),
    ({**TOOL, "args": [{"when": "nope", "args": ["-x"]}]}, "when 'nope' is not an input"),
    ({**TOOL, "command": ["run", "{x}"]}, "placeholders go in `args`"),
    ({**TOOL, "inputs": [param("x"), param("x")]}, "input names must be unique"),
    ({**TOOL, "inputs": [param("cpu", "int")]}, "reserved for the runtime"),
    ({**TOOL, "outputs": [param("o", "directory", data="hydrowf/d")]}, "a directory output needs a `path`"),
    ({**TOOL, "inputs": [param("s", path="x")]}, "only file/directory/config parameters have a `path`"),
    ({**TOOL, "inputs": [param("f", "file", data="hydrowf/d", path="/etc/passwd")]}, "must be a relative path"),
    ({**TOOL, "files": {"a/../../x": ""}}, "'..' is not allowed"),
    ({**TOOL, "workdir": "work"}, "must be an absolute path"),
    ({**TOOL, "inputs": [param("f", "file", data="hydrowf/d", default="x")]}, "file parameter can't take a constant"),
    ({**TOOL, "inputs": [param("n", "int", default="6")]}, "'6' is not a int"),
    ({**TOOL, "inputs": [param("s", "enum", symbols=["a"], default="b")]}, "'b' is not one of"),
    ({**TOOL, "inputs": [param("n", "int", pattern=r"\d+")]},
     "only string, file, directory and dataset parameters have a `pattern`"),
    ({**TOOL, "inputs": [param("f", "file", data="hydrowf/d", pattern="(?=x).+")]},
     r"the only \(\? group is \(\?:\.\.\.\)"),
    ({**TOOL, "inputs": [param("s", pattern="(")]}, r"pattern '\(' is not one pydantic's regex engine takes"),
    ({**TOOL, "inputs": [param("s", pattern="a(?=b)")]}, r"the only \(\? group is \(\?:"),  # lookahead
    ({**TOOL, "inputs": [param("s", pattern="(?i)gage")]}, r"the only \(\? group is \(\?:"),  # inline flag
    ({**TOOL, "inputs": [param("s", pattern="(?P<n>a)")]}, r"the only \(\? group is \(\?:"),  # named group
    ({**TOOL, "inputs": [param("s", pattern="a)|(b")]}, "is not one pydantic's regex engine takes"),  # unbalanced
    ({**TOOL, "inputs": [param("s", pattern=r"gage-\d+", default="cat-1")]}, r"default 'cat-1' does not match"),
    ({**TOOL, "outputs": [param("o", "file", data="hydrowf/d", path="{run}.txt")]},
     r"\{run\} is only known when the run starts"),
    ({**TOOL, "files": {"{run}/marker": ""}}, r"files .*\{run\} is only known when the run starts"),
    ({**TOOL, "files": {"{nope}/marker": ""}}, r"files .*\{nope\} is not an input"),
    # written into the template as they are: what Argo or Kubernetes would rewrite is refused
    ({**TOOL, "files": {"run.py": "p.replace('{{id}}', i)"}}, r"files run.py: holds '\{\{', which Argo fills in"),
    ({**TOOL, "files": {"run.sh": "echo $(date)"}}, r"files run.sh: holds '\$\(', which Kubernetes expands"),
    ({**TOOL, "files": {"run.sh": "echo $$"}}, r"files run.sh: holds '\$\$', which Kubernetes turns into \$"),
])
def test_invalid_tools_are_rejected(bad, message):
    with pytest.raises(ValidationError, match=message):
        ENTRIES.validate_python([bad])


@pytest.mark.parametrize("good", [
    {**TOOL, "inputs": [param("n", "int", optional=True, default=1)], "args": ["{n}"]},     # default: always set
    {**TOOL, "inputs": [param("m", optional=True)], "args": [{"when": "m", "args": ["--m", "{m}"]}]},
    {**TOOL, "args": ["{workdir}/out", "{cpu}"]},                                           # no command: ENTRYPOINT
    {**TOOL, "args": ["--id", "{run}"], "env": {"RUN": "{run}"}},                           # {run}: args and env
    {**TOOL, "files": {"run.py": 'ID = "{" "{id}" "}"; d = {"a": {"b": 1}}; s = "$HOME ${X}"'}},   # } } and $ alone
])
def test_valid_tools_pass(good):
    ENTRIES.validate_python([good])


def test_fill_formats_like_a_command_line():
    assert fill("{a} {b} {c} {d}", {"a": True, "b": 4.0, "c": 0.5, "d": "x"}) == "true 4 0.5 x"


DATES = {"feature": "gage-01646500", "start_date": "2020-01-01", "end_date": "2020-01-31"}


def test_argv_drops_groups_whose_input_is_unset():
    tool = TOOLS["hydrowf/ngiab-preprocess"]
    assert tool.argv(values(tool, **DATES)) == [
        "--output_root", "/work", "-o", "/work/ngen-run", "-s", "-f", "-r",
        "-i", "gage-01646500", "--start_date", "2020-01-01", "--end_date", "2020-01-31",
        "--source", "nwm", "--subset_type", "nexus", "--precip_max_gap", "6"]


def test_argv_keeps_groups_whose_input_is_set():
    tool = TOOLS["hydrowf/ngiab-preprocess"]
    argv = tool.argv(values(tool, **DATES, model="lstm", nwm_gw=True))
    assert argv[argv.index("2020-01-31") + 1] == "--lstm"
    assert argv[argv.index("nexus") + 1] == "--nwm_gw"


def test_argv_fills_runtime_values():
    tool = TOOLS["hydrowf/ngiab-run"]
    assert tool.argv(values(tool, ngen_run="/work/ngen-run")) == ["/work/ngen-run", "auto", "4", "local"]


def test_patterns_run_in_linear_time():
    # (a+)+ backtracks exponentially in Python's re; pydantic's Rust engine doesn't
    started = time.perf_counter()
    assert value_problem("string", [], "a" * 1000 + "!", "(a+)+") == f"{'a' * 1000 + '!'!r} does not match (a+)+"
    assert time.perf_counter() - started < 1


def test_a_pattern_matches_whole_values_even_with_alternatives():
    assert value_problem("string", [], "cat-1", "gage-1|cat-1") is None
    assert value_problem("string", [], "xcat-1", "gage-1|cat-1") == "'xcat-1' does not match gage-1|cat-1"
    assert value_problem("string", [], "gage-1x", "gage-1|cat-1") == "'gage-1x' does not match gage-1|cat-1"


def test_an_escaped_parenthesis_before_a_question_mark_is_a_literal():
    [tool] = ENTRIES.validate_python([{**TOOL, "inputs": [param("s", pattern=r"\(?x")]}])   # an optional "(", then x
    assert value_problem("string", [], "(x", tool.inputs[0].pattern) is None


def test_a_file_parameter_may_carry_a_pattern():
    tool = Tool.model_validate({**TOOL, "inputs": [param("f", "file", data="hydrowf/d", pattern=r".+\.gpkg")]})
    assert tool.inputs[0].pattern == r".+\.gpkg"


def test_a_datatypes_pattern_follows_the_registry_rules():
    datatype = {"kind": "datatype", "id": "hydrowf/d", "version": "1.0.0", "title": "d",
                "storage": {"driver": "stac", "format": "other"}}
    assert ENTRIES.validate_python([{**datatype, "pattern": r".+\.gpkg"}])[0].pattern == r".+\.gpkg"
    with pytest.raises(ValidationError, match=r"datatype hydrowf/d: pattern '\(\?=x\)': the only \(\? group"):
        ENTRIES.validate_python([{**datatype, "pattern": "(?=x)"}])


def test_an_output_has_no_pattern():
    with pytest.raises(ValidationError, match="output o: only inputs have a `pattern`"):
        Tool.model_validate({**TOOL, "outputs": [param("o", "file", data="hydrowf/d", path="o", pattern=".+")]})
