#!/bin/sh
# Vendored verbatim from AFK-surf/pion scripts/check-ci-policy.sh @ 3ce68b25c38f0c548c39889f92d0801c31f6e098 (MIT).
# Static CI policy linter for Pion ecosystem GitHub Actions workflows.
# Zero external dependencies (POSIX sh + Python 3 standard library; no PyYAML).
#
# Usage:
#   sh scripts/check-ci-policy.sh [--default-branch <name>] [--allow-legacy-shard <workflow>:<job>=<max_total>]... [--allow-notarize-timeout <workflow>:<job>]...
#                                 [--max-timeout <N>] [--no-require-timing] [--forbid-pr-cache-save]
#                                 [--isolate-write-jobs <workflow>:<job>=<sha256>]... [repo_root]
#                                 [--no-check-path-deps] [--check-native-glue] [--native-allowlist <file>]
#   sh scripts/check-ci-policy.sh --print-write-job-pin <workflow>:<job> [repo_root]
#   sh scripts/check-ci-policy.sh --print-native-allowlist [repo_root]
#   sh scripts/check-ci-policy.sh --self-test
#
# Defaults are the Pion profile (`timeout-minutes <= 3`, JOB_START_EPOCH + `CI duration > 60s` timing).
# Other org repositories keep every org-wide hard rule but may pass `--max-timeout 5 --no-require-timing`.
# [no-shard]: a matrix may expand to several jobs only when each job's resolved `runs-on` differs (statically
# expandable; an --allow-legacy-shard cap is counted for any matrix); [timeout]: --allow-notarize-timeout only for
# a job whose tag/dispatch-gated step calls `xcrun notarytool submit` (in its run: or a script that run: runs).
# Org-wide rules: [timeout] [no-shard] [cache-warm] [cache-negation] [shell-wait] [concurrency] [required-gate] [untrusted-checkout]
# [concurrency-main] [macos-image-version] [empty-env-image-version] [cache-parity]; opt-in: [pr-cache-save]
# [write-isolation].
# [write-isolation] (--isolate-write-jobs, repeatable): in a workflow that runs code not yet merged
# (pull_request, pull_request_target, merge_group): the top-level `permissions:` is an explicit
# mapping of read/none values only; every job's `permissions:` is absent or such a mapping, except
# the pinned jobs; a pinned job must exist and its pin (sha256 of the canonical JSON of the job as
# parsed, plus the workflow's top-level `env` and `defaults.run`) must match. Duplicate mapping
# keys fail. A regression check before merging, not an enforcement boundary: a candidate tree can
# change both the workflow and this script; reviewers own changes to them and to the pins.
# [path-dep-escape] (default on, --no-check-path-deps turns it off): every `path` of a pion.toml
# `[dependencies]` / `[dev-dependencies]` / `[workspace.dependencies]` / `[target.*.dependencies]` entry
# (inline table, dotted key or `[dependencies.<name>]` sub-table) and every `[workspace]` `members` /
# `default-members` / `exclude` entry stays inside the repository root (the git top-level holding repo_root,
# else repo_root), both lexically and after symlinks (on disk and committed in HEAD, so a sparse checkout
# cannot hide one), compared by path components; absolute paths fail, workspace globs are expanded, and a
# symlinked pion.toml must stay inside. Manifests are read with tomllib (Python 3.11+) or a built-in TOML reader.
# [native-std-bypass] (opt-in --check-native-glue, for application repositories, not pion/invar/pion-native):
# .c/.cc/.cpp/.cxx/.h/.hh/.hpp/.hxx/.m/.mm/.swift sources, any case (outside vendor/third_party/build/Pods/...
# and hidden directories; symlinks followed only inside the repository; comments, string literals and
# #error/#warning lines ignored, Swift interpolations scanned as code) may not call native APIs that std/* or pion-native cover
# (http-client, tls-stack, local-ipc, sqlite, keyring, proc-spawn; `--help` lists the symbols). Existing debt
# goes in --native-allowlist <file> as `<rel_posix_path>:<rule>=<max_count>` lines; it only shrinks: a count
# above its cap or an unlisted hit fails, and a cap above the actual count fails [native-std-bypass-ratchet].
# --print-native-allowlist prints the current baseline in that format.
set -eu

exec python3 - "$@" <<'PYEOF'
import copy
import json
import os
import re
import subprocess
import sys
import tempfile

FORBIDDEN_MATRIX_KEYS = frozenset({"shard", "shards", "chunk", "split", "part", "batch"})
FORBIDDEN_JOB_SUFFIX_RE = re.compile(r"-(?:shard|part|split)-?\d+$", re.IGNORECASE)
PION_REF_RE = re.compile(r"\b(?:pion|pionc|PION_CACHE_DIR)\b")
TIMEOUT_EXPR_RE = re.compile(r"^\$\{\{(.*)\}\}$", re.DOTALL)
TIMEOUT_FALLBACK_END_RE = re.compile(r"^(.+?)\s*\|\|\s*([1-9]\d*)$")
TIMEOUT_COND_AND_N_RE = re.compile(r"^(.+?)\s+&&\s+([1-9]\d*)$")
SAFE_RELEASE_ATOM_RES = (
    re.compile(r"^startsWith\(\s*github\.ref\s*,\s*['\"]refs/tags/['\"]\s*\)$"),
    re.compile(r"^github\.ref_type\s*==\s*['\"]tag['\"]$"),
    re.compile(r"^github\.event_name\s*==\s*['\"]workflow_dispatch['\"]$"),
)
END_TEST_WAIT_RE = re.compile(
    r"^\s*(?:\[\[.*?\]\]|\[[^\]]*\]|test\s+.+?)\s*&&\s*wait(?:\s|$)"
)
BLOCK_SCALAR_HDR_RE = re.compile(r"^([|>])([+-]?\d*|\d*[+-]?)$")
YAML_ANCHOR_RE = re.compile(r"^&([^\s,\[\]\{\}]+)(?:\s+(.*))?$")
YAML_ALIAS_RE = re.compile(r"^\*([^\s,\[\]\{\}]+)$")


# ---------------------------------------------------------------------------
# Pure Python stdlib recursive-descent YAML subset parser
# Supports: block mappings, block sequences (including same-indent sequences
# under mapping keys), multiline flow mappings/sequences, single/double quoted
# and plain scalars, literal (|) and folded (>) block scalars with chomping
# indicators, and comment stripping outside quotes/block scalars.
# ---------------------------------------------------------------------------

class YamlParseError(Exception):
    pass


def strip_yaml_comment(text: str) -> str:
    """Strip an unquoted YAML comment (# at start or preceded by whitespace)."""
    in_single = False
    in_double = False
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == "'" and not in_double:
            if in_single and i + 1 < n and text[i + 1] == "'":
                i += 2
                continue
            in_single = not in_single
        elif ch == '"' and not in_single:
            if in_double and ch == '"':
                # count preceding backslashes
                bs = 0
                j = i - 1
                while j >= 0 and text[j] == "\\":
                    bs += 1
                    j -= 1
                if bs % 2 == 0:
                    in_double = False
            else:
                in_double = True
        elif ch == "#" and not in_single and not in_double:
            if i == 0 or text[i - 1].isspace():
                return text[:i].rstrip()
        i += 1
    return text.rstrip()


def decode_double_quoted(inner: str) -> str:
    out = []
    i = 0
    n = len(inner)
    escapes = {
        "n": "\n",
        "r": "\r",
        "t": "\t",
        "\\": "\\",
        '"': '"',
        "/": "/",
        "0": "\0",
        " ": " ",
    }
    while i < n:
        ch = inner[i]
        if ch == "\\" and i + 1 < n:
            nxt = inner[i + 1]
            if nxt in escapes:
                out.append(escapes[nxt])
                i += 2
                continue
            if nxt == "x" and i + 3 < n:
                try:
                    out.append(chr(int(inner[i + 2 : i + 4], 16)))
                    i += 4
                    continue
                except ValueError:
                    pass
            if nxt == "u" and i + 5 < n:
                try:
                    out.append(chr(int(inner[i + 2 : i + 6], 16)))
                    i += 6
                    continue
                except ValueError:
                    pass
            out.append(nxt)
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def decode_scalar(raw: str):
    s = raw.strip()
    if s == "" or s in ("null", "Null", "NULL", "~"):
        return None
    if len(s) >= 2 and s[0] == "'" and s[-1] == "'":
        return s[1:-1].replace("''", "'")
    if len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        return decode_double_quoted(s[1:-1])
    return s


def find_mapping_colon(text: str) -> int:
    """Return index of ':' that separates key and value in a block mapping line, or -1."""
    in_single = False
    in_double = False
    flow_depth = 0
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == "'" and not in_double:
            if in_single and i + 1 < n and text[i + 1] == "'":
                i += 2
                continue
            in_single = not in_single
        elif ch == '"' and not in_single:
            if in_double:
                bs = 0
                j = i - 1
                while j >= 0 and text[j] == "\\":
                    bs += 1
                    j -= 1
                if bs % 2 == 0:
                    in_double = False
            else:
                in_double = True
        elif not in_single and not in_double:
            if ch in "[{":
                flow_depth += 1
            elif ch in "]}":
                flow_depth = max(0, flow_depth - 1)
            elif ch == ":" and flow_depth == 0:
                if i + 1 == n or text[i + 1].isspace():
                    return i
            elif ch == "#" and (i == 0 or text[i - 1].isspace()):
                return -1
        i += 1
    return -1


MAX_ALIAS_NODES = 100000


def count_yaml_nodes(val) -> int:
    count = 0
    stack = [val]
    while stack:
        cur = stack.pop()
        count += 1
        if count > MAX_ALIAS_NODES:
            return count
        if isinstance(cur, dict):
            stack.extend(cur.values())
        elif isinstance(cur, list):
            stack.extend(cur)
    return count


class AnchorState:
    """Shared YAML anchor table with duplicate/cycle fail-closed checks and expansion cap."""

    def __init__(self):
        self.anchors = {}
        self.in_progress = set()
        self.expanded_nodes = 0

    def begin(self, name: str, ctx: str = ""):
        if name in self.anchors or name in self.in_progress:
            raise YamlParseError(f"{ctx}duplicate YAML anchor &{name}")
        self.in_progress.add(name)

    def finish(self, name: str, val, ctx: str = ""):
        self.in_progress.discard(name)
        if name in self.anchors:
            raise YamlParseError(f"{ctx}duplicate YAML anchor &{name}")
        self.anchors[name] = copy.deepcopy(val)

    def resolve(self, name: str, ctx: str = ""):
        if name in self.in_progress:
            raise YamlParseError(f"{ctx}cyclic YAML alias *{name}")
        if name not in self.anchors:
            raise YamlParseError(f"{ctx}undefined YAML alias *{name}")
        target = self.anchors[name]
        added = count_yaml_nodes(target)
        if self.expanded_nodes + added > MAX_ALIAS_NODES:
            raise YamlParseError(
                f"{ctx}YAML alias expansion limit exceeded (>{MAX_ALIAS_NODES} nodes)"
            )
        self.expanded_nodes += added
        return copy.deepcopy(target)


def validate_mapping_key(raw_key: str, is_quoted: bool, ctx: str = "") -> str:
    """Decode and validate a YAML mapping key, failing closed on key anchors/aliases/tags, explicit '?', and `<<`."""
    if not is_quoted:
        stripped = raw_key.strip()
        if stripped.startswith(("&", "*", "!")):
            raise YamlParseError(
                f"{ctx}unsupported anchor/alias/tag on mapping key {stripped!r}"
            )
        if stripped == "?" or stripped.startswith(("? ", "?\t")):
            raise YamlParseError(
                f"{ctx}unsupported explicit YAML mapping key indicator '?' in {stripped!r}"
            )
        decoded = decode_scalar(stripped)
        key_str = "" if decoded is None else str(decoded)
        if key_str == "<<":
            raise YamlParseError(
                f"{ctx}unsupported YAML merge key '<<' (GitHub Actions supports anchors/aliases only)"
            )
        return key_str
    return str(raw_key)


class FlowParser:
    """Recursive-descent parser for YAML flow collections ({...} and [...])."""

    def __init__(self, text: str, anchors=None):
        self.text = text
        self.n = len(text)
        self.pos = 0
        self.anchors = anchors if anchors is not None else AnchorState()

    def skip_ws_and_comments(self):
        while self.pos < self.n:
            ch = self.text[self.pos]
            if ch in " \t\r\n":
                self.pos += 1
            elif ch == "#":
                while self.pos < self.n and self.text[self.pos] != "\n":
                    self.pos += 1
            else:
                break

    def parse(self):
        self.skip_ws_and_comments()
        val = self.parse_value()
        self.skip_ws_and_comments()
        if self.pos != self.n:
            raise YamlParseError(f"unexpected trailing flow token at pos {self.pos}: {self.text[self.pos:]!r}")
        return val

    def parse_value(self):
        self.skip_ws_and_comments()
        if self.pos >= self.n:
            return None
        ch = self.text[self.pos]
        if ch == "&":
            start = self.pos + 1
            self.pos += 1
            while self.pos < self.n and self.text[self.pos] not in " \t\r\n,[]{}":
                self.pos += 1
            aname = self.text[start : self.pos]
            if not aname:
                raise YamlParseError(f"empty YAML anchor in flow collection at pos {start}")
            self.anchors.begin(aname)
            val = self.parse_value()
            self.anchors.finish(aname, val)
            return val
        if ch == "*":
            start = self.pos + 1
            self.pos += 1
            while self.pos < self.n and self.text[self.pos] not in " \t\r\n,[]{}":
                self.pos += 1
            aname = self.text[start : self.pos]
            return self.anchors.resolve(aname)
        if ch == "{":
            return self.parse_mapping()
        if ch == "[":
            return self.parse_sequence()
        if ch == "'":
            return self.parse_single_quoted()
        if ch == '"':
            return self.parse_double_quoted()
        return self.parse_plain(stop_chars=",]}")

    def parse_single_quoted(self) -> str:
        self.pos += 1  # skip opening '
        out = []
        while self.pos < self.n:
            ch = self.text[self.pos]
            if ch == "'":
                if self.pos + 1 < self.n and self.text[self.pos + 1] == "'":
                    out.append("'")
                    self.pos += 2
                else:
                    self.pos += 1
                    return "".join(out)
            else:
                out.append(ch)
                self.pos += 1
        raise YamlParseError("unterminated single-quoted string in flow collection")

    def parse_double_quoted(self) -> str:
        self.pos += 1  # skip opening "
        start = self.pos
        while self.pos < self.n:
            ch = self.text[self.pos]
            if ch == "\\":
                self.pos += 2
            elif ch == '"':
                inner = self.text[start : self.pos]
                self.pos += 1
                return decode_double_quoted(inner)
            else:
                self.pos += 1
        raise YamlParseError("unterminated double-quoted string in flow collection")

    def parse_plain(self, stop_chars: str):
        start = self.pos
        while self.pos < self.n:
            ch = self.text[self.pos]
            if ch in stop_chars:
                break
            if ch == ":" and (
                ":" in stop_chars
                or self.pos + 1 == self.n
                or self.text[self.pos + 1] in " \t\r\n,[]{}"
            ):
                break
            if ch == "#" and self.pos > start and self.text[self.pos - 1].isspace():
                break
            self.pos += 1
        return decode_scalar(self.text[start : self.pos].strip())

    def parse_sequence(self):
        self.pos += 1  # skip [
        items = []
        while True:
            self.skip_ws_and_comments()
            if self.pos >= self.n:
                raise YamlParseError("unterminated flow sequence '['")
            if self.text[self.pos] == "]":
                self.pos += 1
                return items
            ch = self.text[self.pos]
            if ch in ("'", '"'):
                raw_item = (
                    self.parse_single_quoted()
                    if ch == "'"
                    else self.parse_double_quoted()
                )
                self.skip_ws_and_comments()
                if self.pos < self.n and self.text[self.pos] == ":":
                    key = validate_mapping_key(raw_item, True)
                    self.pos += 1
                    self.skip_ws_and_comments()
                    val = (
                        None
                        if (self.pos < self.n and self.text[self.pos] in ",]")
                        else self.parse_value()
                    )
                    items.append({key: val})
                else:
                    items.append(raw_item)
            elif ch in ("{", "[", "&", "*"):
                val = self.parse_value()
                self.skip_ws_and_comments()
                if self.pos < self.n and self.text[self.pos] == ":":
                    raise YamlParseError(
                        f"unsupported complex/anchored/aliased mapping key in flow sequence at pos {self.pos}"
                    )
                items.append(val)
            else:
                start = self.pos
                raw_item = self.parse_plain(stop_chars=",]}")
                raw_slice = self.text[start : self.pos].strip()
                self.skip_ws_and_comments()
                if self.pos < self.n and self.text[self.pos] == ":":
                    key = validate_mapping_key(raw_slice, False)
                    self.pos += 1
                    self.skip_ws_and_comments()
                    val = (
                        None
                        if (self.pos < self.n and self.text[self.pos] in ",]")
                        else self.parse_value()
                    )
                    items.append({key: val})
                else:
                    items.append(raw_item)
            self.skip_ws_and_comments()
            if self.pos < self.n and self.text[self.pos] == ",":
                self.pos += 1
                continue
            if self.pos < self.n and self.text[self.pos] == "]":
                self.pos += 1
                return items
            raise YamlParseError(f"expected ',' or ']' in flow sequence at pos {self.pos}")

    def parse_mapping(self):
        self.pos += 1  # skip {
        mapping = {}
        while True:
            self.skip_ws_and_comments()
            if self.pos >= self.n:
                raise YamlParseError("unterminated flow mapping '{'")
            if self.text[self.pos] == "}":
                self.pos += 1
                return mapping
            ch = self.text[self.pos]
            is_quoted = False
            if ch == "'":
                raw_key = self.parse_single_quoted()
                is_quoted = True
            elif ch == '"':
                raw_key = self.parse_double_quoted()
                is_quoted = True
            else:
                # Key stops at ':' followed by whitespace/comma/}/] or end
                start = self.pos
                while self.pos < self.n:
                    c = self.text[self.pos]
                    if c == ":" and (
                        self.pos + 1 == self.n
                        or self.text[self.pos + 1] in " \t\r\n,}]"
                    ):
                        break
                    if c in ",}":
                        break
                    self.pos += 1
                raw_key = self.text[start : self.pos].strip()
            key = validate_mapping_key(raw_key, is_quoted)
            self.skip_ws_and_comments()
            if self.pos < self.n and self.text[self.pos] == ":":
                self.pos += 1
                self.skip_ws_and_comments()
                if self.pos < self.n and self.text[self.pos] in ",}":
                    val = None
                else:
                    val = self.parse_value()
            else:
                val = None
            if key in mapping:
                _DUP_SINK.append(str(key))
            mapping[key] = val
            self.skip_ws_and_comments()
            if self.pos < self.n and self.text[self.pos] == ",":
                self.pos += 1
                continue
            if self.pos < self.n and self.text[self.pos] == "}":
                self.pos += 1
                return mapping
            raise YamlParseError(f"expected ',' or '}}' in flow mapping at pos {self.pos}")


def flow_balance_delta(text: str) -> int:
    """Compute net bracket depth change for a flow line (ignoring quotes & comments)."""
    in_single = False
    in_double = False
    delta = 0
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == "'" and not in_double:
            if in_single and i + 1 < n and text[i + 1] == "'":
                i += 2
                continue
            in_single = not in_single
        elif ch == '"' and not in_single:
            if in_double:
                bs = 0
                j = i - 1
                while j >= 0 and text[j] == "\\":
                    bs += 1
                    j -= 1
                if bs % 2 == 0:
                    in_double = False
            else:
                in_double = True
        elif not in_single and not in_double:
            if ch in "[{":
                delta += 1
            elif ch in "]}":
                delta -= 1
            elif ch == "#" and (i == 0 or text[i - 1].isspace()):
                break
        i += 1
    return delta


class YamlParser:
    """Recursive-descent parser for the GitHub Actions YAML subset."""

    def __init__(self, text: str):
        self.lines = text.splitlines()
        self.n = len(self.lines)
        self.idx = 0
        self.anchors = AnchorState()

    def skip_blank_and_comments(self):
        while self.idx < self.n:
            s = self.lines[self.idx].strip()
            if s == "" or s.startswith("#") or s in ("---", "..."):
                self.idx += 1
            else:
                break

    def peek_indent_and_text(self):
        self.skip_blank_and_comments()
        if self.idx >= self.n:
            return None, None
        raw = self.lines[self.idx]
        if "\t" in raw[: len(raw) - len(raw.lstrip(" \t"))]:
            raise YamlParseError(f"line {self.idx + 1}: tabs not allowed in indentation")
        indent = len(raw) - len(raw.lstrip(" "))
        return indent, raw[indent:]

    def parse(self):
        indent, text = self.peek_indent_and_text()
        if indent is None:
            return None
        return self.parse_block_node(indent)

    def parse_block_node(self, min_indent: int):
        indent, text = self.peek_indent_and_text()
        if indent is None or indent < min_indent:
            return None
        if text == "-" or text.startswith("- "):
            return self.parse_block_sequence(indent)
        if text.startswith("{") or text.startswith("["):
            return self.parse_multiline_flow(text)
        if find_mapping_colon(text) != -1:
            return self.parse_block_mapping(indent)
        # Plain/quoted scalar
        self.idx += 1
        return decode_scalar(strip_yaml_comment(text))

    def parse_multiline_flow(self, first_text: str):
        buf = [first_text]
        depth = flow_balance_delta(first_text)
        self.idx += 1
        while depth > 0 and self.idx < self.n:
            line = self.lines[self.idx]
            buf.append(line)
            depth += flow_balance_delta(line)
            self.idx += 1
        if depth != 0:
            raise YamlParseError(f"unbalanced flow collection near line {self.idx}")
        return FlowParser("\n".join(buf), self.anchors).parse()

    def parse_block_scalar(self, header: str, parent_indent: int) -> str:
        m = BLOCK_SCALAR_HDR_RE.match(header)
        if not m:
            raise YamlParseError(f"invalid block scalar header: {header!r}")
        style = m.group(1)  # '|' or '>'
        mods = m.group(2)
        chomp = "clip"
        explicit_indent = None
        for ch in mods:
            if ch == "-":
                chomp = "strip"
            elif ch == "+":
                chomp = "keep"
            elif ch.isdigit():
                explicit_indent = int(ch)

        raw_lines = []
        block_indent = (parent_indent + explicit_indent) if explicit_indent else None
        while self.idx < self.n:
            raw = self.lines[self.idx]
            if raw.strip() == "":
                raw_lines.append("")
                self.idx += 1
                continue
            ind = len(raw) - len(raw.lstrip(" "))
            if ind <= parent_indent:
                break
            if block_indent is None:
                block_indent = ind
            if ind < block_indent:
                break
            raw_lines.append(raw[block_indent:])
            self.idx += 1

        # Count trailing empty lines for chomping
        trailing_empty = 0
        while raw_lines and raw_lines[-1] == "":
            raw_lines.pop()
            trailing_empty += 1

        if not raw_lines:
            return "\n" * trailing_empty if chomp == "keep" else ""

        if style == "|":
            body = "\n".join(raw_lines)
        else:
            # YAML folded scalar (>): fold single newlines between non-indented
            # non-empty lines into spaces; preserve blank lines and newlines
            # around more-indented lines.
            parts = []
            i = 0
            m_len = len(raw_lines)
            while i < m_len:
                cur = raw_lines[i]
                if cur == "":
                    parts.append("\n")
                    i += 1
                    continue
                is_more_indented = cur[0] in (" ", "\t")
                parts.append(cur)
                if i + 1 < m_len:
                    nxt = raw_lines[i + 1]
                    if nxt == "":
                        # Blank line(s) follow: first blank line separates paragraphs
                        if is_more_indented:
                            parts.append("\n")
                    else:
                        nxt_more_indented = nxt[0] in (" ", "\t")
                        if is_more_indented or nxt_more_indented:
                            parts.append("\n")
                        else:
                            parts.append(" ")
                i += 1
            body = "".join(parts)

        if chomp == "strip":
            return body
        if chomp == "keep":
            return body + "\n" + ("\n" * trailing_empty)
        return body + "\n"

    def parse_inline_value(self, rest: str, parent_indent: int):
        rest_clean = strip_yaml_comment(rest).strip()
        anchor_m = YAML_ANCHOR_RE.match(rest_clean)
        if anchor_m:
            aname = anchor_m.group(1)
            rem = (anchor_m.group(2) or "").strip()
            ctx = f"line {self.idx}: "
            self.anchors.begin(aname, ctx)
            val = self.parse_inline_value(rem, parent_indent)
            self.anchors.finish(aname, val, ctx)
            return val

        alias_m = YAML_ALIAS_RE.match(rest_clean)
        if alias_m:
            aname = alias_m.group(1)
            return self.anchors.resolve(aname, f"line {self.idx}: ")

        if rest_clean == "":
            nxt_indent, nxt_text = self.peek_indent_and_text()
            if nxt_indent is None:
                return None
            if nxt_indent > parent_indent:
                return self.parse_block_node(nxt_indent)
            # Same-indent block sequence under a mapping key (valid YAML, e.g. `steps:\n- run:`)
            if nxt_indent == parent_indent and (nxt_text == "-" or nxt_text.startswith("- ")):
                return self.parse_block_sequence(nxt_indent)
            return None

        if BLOCK_SCALAR_HDR_RE.match(rest_clean):
            return self.parse_block_scalar(rest_clean, parent_indent)

        if rest_clean.startswith("{") or rest_clean.startswith("["):
            # Rewind idx by 1 so parse_multiline_flow consumes from current line's remainder
            buf = [rest_clean]
            depth = flow_balance_delta(rest_clean)
            while depth > 0 and self.idx < self.n:
                line = self.lines[self.idx]
                buf.append(line)
                depth += flow_balance_delta(line)
                self.idx += 1
            if depth != 0:
                raise YamlParseError(f"unbalanced flow collection near line {self.idx}")
            return FlowParser("\n".join(buf), self.anchors).parse()

        # Check for multiline plain scalar continuation
        val_parts = [rest_clean]
        if not (
            (rest_clean.startswith("'") and rest_clean.endswith("'") and len(rest_clean) >= 2)
            or (rest_clean.startswith('"') and rest_clean.endswith('"') and len(rest_clean) >= 2)
        ):
            while self.idx < self.n:
                raw = self.lines[self.idx]
                s = raw.strip()
                if s == "" or s.startswith("#"):
                    break
                ind = len(raw) - len(raw.lstrip(" "))
                if ind <= parent_indent:
                    break
                if s == "-" or s.startswith("- ") or find_mapping_colon(s) != -1:
                    break
                val_parts.append(strip_yaml_comment(s).strip())
                self.idx += 1
        return decode_scalar(" ".join(val_parts))

    def parse_block_mapping(self, map_indent: int, initial_entry=None):
        mapping = {}
        if initial_entry is not None:
            k, v = initial_entry
            mapping[str(k)] = v

        while True:
            indent, text = self.peek_indent_and_text()
            if indent is None or indent < map_indent:
                break
            if indent > map_indent:
                raise YamlParseError(
                    f"line {self.idx + 1}: unexpected indentation {indent} (expected {map_indent})"
                )
            if text == "-" or text.startswith("- "):
                break
            colon = find_mapping_colon(text)
            if colon == -1:
                raise YamlParseError(f"line {self.idx + 1}: expected mapping key: value, got {text!r}")
            raw_key = text[:colon].strip()
            is_quoted = (
                (raw_key.startswith("'") and raw_key.endswith("'") and len(raw_key) >= 2)
                or (raw_key.startswith('"') and raw_key.endswith('"') and len(raw_key) >= 2)
            )
            key = validate_mapping_key(
                decode_scalar(raw_key) if is_quoted else raw_key,
                is_quoted,
                f"line {self.idx + 1}: ",
            )
            rest = text[colon + 1 :]
            self.idx += 1
            val = self.parse_inline_value(rest, map_indent)
            if key in mapping:
                _DUP_SINK.append(str(key))
            mapping[key] = val
        return mapping

    def parse_block_sequence(self, seq_indent: int):
        items = []
        while True:
            indent, text = self.peek_indent_and_text()
            if indent is None or indent < seq_indent:
                break
            if indent != seq_indent:
                break
            if not (text == "-" or text.startswith("- ")):
                break

            after_dash_raw = text[1:]
            after_dash_stripped = after_dash_raw.lstrip(" ")
            spaces_after_dash = len(after_dash_raw) - len(after_dash_stripped)
            item_col = seq_indent + 1 + spaces_after_dash
            self.idx += 1

            clean_after = strip_yaml_comment(after_dash_stripped).strip()
            seq_anchor = None
            seq_anchor_ctx = f"line {self.idx}: "
            seq_anchor_m = YAML_ANCHOR_RE.match(clean_after)
            if seq_anchor_m:
                seq_anchor = seq_anchor_m.group(1)
                after_dash_stripped = (seq_anchor_m.group(2) or "").strip()
                clean_after = strip_yaml_comment(after_dash_stripped).strip()
                self.anchors.begin(seq_anchor, seq_anchor_ctx)
            if clean_after == "":
                nxt_indent, _ = self.peek_indent_and_text()
                if nxt_indent is not None and nxt_indent > seq_indent:
                    item_val = self.parse_block_node(nxt_indent)
                else:
                    item_val = None
                if seq_anchor is not None:
                    self.anchors.finish(seq_anchor, item_val, seq_anchor_ctx)
                items.append(item_val)
                continue

            seq_alias_m = YAML_ALIAS_RE.match(clean_after)
            if seq_alias_m:
                aname = seq_alias_m.group(1)
                item_val = self.anchors.resolve(aname, seq_anchor_ctx)
                if seq_anchor is not None:
                    self.anchors.finish(seq_anchor, item_val, seq_anchor_ctx)
                items.append(item_val)
                continue

            if BLOCK_SCALAR_HDR_RE.match(clean_after):
                item_val = self.parse_block_scalar(clean_after, seq_indent)
                if seq_anchor is not None:
                    self.anchors.finish(seq_anchor, item_val, seq_anchor_ctx)
                items.append(item_val)
                continue

            if clean_after.startswith("{") or clean_after.startswith("["):
                buf = [clean_after]
                depth = flow_balance_delta(clean_after)
                while depth > 0 and self.idx < self.n:
                    line = self.lines[self.idx]
                    buf.append(line)
                    depth += flow_balance_delta(line)
                    self.idx += 1
                if depth != 0:
                    raise YamlParseError(f"unbalanced flow collection near line {self.idx}")
                item_val = FlowParser("\n".join(buf), self.anchors).parse()
                if seq_anchor is not None:
                    self.anchors.finish(seq_anchor, item_val, seq_anchor_ctx)
                items.append(item_val)
                continue

            colon = find_mapping_colon(after_dash_stripped)
            if colon != -1:
                if seq_anchor is not None:
                    raise YamlParseError(
                        f"{seq_anchor_ctx}unsupported inline YAML anchor &{seq_anchor} before mapping key; place &{seq_anchor} on its own line"
                    )
                raw_k = after_dash_stripped[:colon].strip()
                k_quoted = (
                    (raw_k.startswith("'") and raw_k.endswith("'") and len(raw_k) >= 2)
                    or (raw_k.startswith('"') and raw_k.endswith('"') and len(raw_k) >= 2)
                )
                k = validate_mapping_key(
                    decode_scalar(raw_k) if k_quoted else raw_k,
                    k_quoted,
                    seq_anchor_ctx,
                )
                rest = after_dash_stripped[colon + 1 :]
                first_val = self.parse_inline_value(rest, item_col)
                item_val = self.parse_block_mapping(
                    item_col, initial_entry=(k, first_val)
                )
                items.append(item_val)
                continue

            # Scalar sequence item
            item_val = decode_scalar(clean_after)
            if seq_anchor is not None:
                self.anchors.finish(seq_anchor, item_val, seq_anchor_ctx)
            items.append(item_val)
        return items


_DUP_SINK = []  # duplicate mapping keys of the last parse_yaml ([write-isolation] rejects them)


def parse_yaml(text: str):
    del _DUP_SINK[:]
    return YamlParser(text).parse()


# ---------------------------------------------------------------------------
# Policy validation helpers
# ---------------------------------------------------------------------------

def ast_contains_pion_ref(node) -> bool:
    if isinstance(node, str):
        return bool(PION_REF_RE.search(node))
    if isinstance(node, list):
        return any(ast_contains_pion_ref(x) for x in node)
    if isinstance(node, dict):
        return any(ast_contains_pion_ref(k) or ast_contains_pion_ref(v) for k, v in node.items())
    return False


def strip_shell_comments(script: str) -> str:
    """Remove shell/pwsh full-line comments and unquoted inline comments."""
    cleaned_lines = []
    for raw in script.splitlines():
        s = raw.strip()
        if not s or s.startswith("#"):
            continue
        # Strip unquoted inline '#' preceded by whitespace (preserving ${#var}, ${a#b}, etc.)
        in_single = False
        in_double = False
        cut = len(raw)
        i = 0
        while i < len(raw):
            ch = raw[i]
            if ch == "'" and not in_double:
                in_single = not in_single
            elif ch == '"' and not in_single:
                if i == 0 or raw[i - 1] != "\\":
                    in_double = not in_double
            elif ch == "#" and not in_single and not in_double:
                if i > 0 and raw[i - 1].isspace():
                    cut = i
                    break
            i += 1
        line = raw[:cut].strip()
        if line:
            cleaned_lines.append(line)
    return "\n".join(cleaned_lines)


def last_executable_shell_line(script: str) -> str:
    cleaned = strip_shell_comments(script)
    if not cleaned:
        return ""
    return cleaned.splitlines()[-1].strip()


def is_always_if(val) -> bool:
    if not isinstance(val, str):
        return False
    s = val.strip()
    if s.startswith("${{") and s.endswith("}}"):
        s = s[3:-2].strip()
    return s.lower() == "always()"


def strip_balanced_parens(s: str) -> str:
    s = s.strip()
    while s.startswith("(") and s.endswith(")"):
        depth = 0
        balanced = True
        for idx, ch in enumerate(s):
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0 and idx < len(s) - 1:
                    balanced = False
                    break
        if balanced and depth == 0:
            s = s[1:-1].strip()
        else:
            break
    return s


def is_valid_timeout_expr(tm: str, max_timeout: int = 3) -> bool:
    m = TIMEOUT_EXPR_RE.match(tm.strip())
    if not m:
        return False
    inner = strip_balanced_parens(m.group(1))
    fm = TIMEOUT_FALLBACK_END_RE.match(inner)
    if not fm or int(fm.group(2)) > max_timeout:
        return False
    lhs = strip_balanced_parens(fm.group(1))
    bm = TIMEOUT_COND_AND_N_RE.match(lhs)
    if not bm:
        return False
    cond = strip_balanced_parens(bm.group(1))
    if not cond:
        return False
    atoms = [strip_balanced_parens(part) for part in cond.split("||")]
    if not atoms or any(not a for a in atoms):
        return False
    return all(any(rx.match(a) for rx in SAFE_RELEASE_ATOM_RES) for a in atoms)


def is_release_gated_if(if_val) -> bool:
    """Return True if step `if:` guarantees execution only on tag/workflow_dispatch."""
    if not isinstance(if_val, str):
        return False
    s = if_val.strip()
    if s.startswith("${{") and s.endswith("}}"):
        s = s[3:-2].strip()
    s = strip_balanced_parens(s)
    if not s:
        return False
    or_branches = [strip_balanced_parens(b) for b in s.split("||")]
    if not or_branches or any(not b for b in or_branches):
        return False
    for branch in or_branches:
        and_atoms = [strip_balanced_parens(a) for a in branch.split("&&")]
        if not any(any(rx.match(a) for rx in SAFE_RELEASE_ATOM_RES) for a in and_atoms):
            return False
    return True


def is_step_timeout_le_max(st: dict, max_timeout: int = 3) -> bool:
    tm = st.get("timeout-minutes")
    if tm is None:
        return False
    s = str(tm).strip()
    return bool(re.fullmatch(r"\d+", s)) and 1 <= int(s) <= max_timeout


# Upper bound on the jobs one `strategy.matrix` may expand to here (GitHub's own limit is 256); checked
# on the product of the axis lengths before any combination is built.
MATRIX_MAX_JOBS = 10000


def expand_matrix_combos(matrix):
    """Expand a static `strategy.matrix` into its jobs (a list of {axis: value} dicts), following
    GitHub's rules for `include` (an item that matches existing combinations on their original axes
    extends them, any other item adds a job) and `exclude`. Returns (combos, None), or (None, why) when
    it cannot be expanded statically or is too large."""
    if not isinstance(matrix, dict):
        return None, "is an expression, not a mapping of listed values"
    base_axes = {k: v for k, v in matrix.items() if k not in ("include", "exclude")}
    size = 1
    for k, v in base_axes.items():
        if not isinstance(v, list):
            return None, f"axis `{k}` is not a list of values"
        size *= len(v)
        if size > MATRIX_MAX_JOBS:
            return None, f"expands to more than {MATRIX_MAX_JOBS} jobs"
    inc = matrix.get("include")
    exc = matrix.get("exclude")
    for name, val in (("include", inc), ("exclude", exc)):
        if val is not None and (not isinstance(val, list) or not all(isinstance(e, dict) for e in val)):
            return None, f"`{name}` is not a list of mappings"
    if (size if base_axes else 0) + len(inc or []) > MATRIX_MAX_JOBS:
        return None, f"expands to more than {MATRIX_MAX_JOBS} jobs"
    combos = [{}]
    for k, v in base_axes.items():
        combos = [dict(c, **{k: item}) for c in combos for item in v]
    if not base_axes:
        combos = []
    if exc:
        combos = [c for c in combos if not any(all(c.get(k) == v for k, v in e.items()) for e in exc)]
    originals = [dict(c) for c in combos]  # only these can be extended; an added item is a job of its own
    for item in inc or []:
        hit = False
        for i, orig in enumerate(originals):
            if all(orig.get(k) == v for k, v in item.items() if k in orig):
                combos[i].update({k: v for k, v in item.items() if k not in orig})
                hit = True
        if not hit:
            combos.append(dict(item))
    return combos, None


EXPR_RE = re.compile(r"\$\{\{(.*?)\}\}", re.DOTALL)
MATRIX_PATH_STEP_RE = re.compile(r"""\.([A-Za-z_][\w-]*)|\[\s*'([^']*)'\s*\]|\[\s*"([^"]*)"\s*\]""")


def matrix_ref_path(expr: str):
    """`matrix.os`, `matrix.cfg.os`, `matrix['image']` -> the keys; None for any other expression."""
    s = expr.strip()
    if not s.startswith("matrix"):
        return None
    rest = s[len("matrix"):]
    keys = []
    while rest:
        m = MATRIX_PATH_STEP_RE.match(rest)
        if not m:
            return None
        keys.append(next(g for g in m.groups() if g is not None))
        rest = rest[m.end():].lstrip()
    return keys or None


def resolve_matrix_value(val, combo: dict):
    """`val` (a `runs-on` value) with every `${{ matrix... }}` replaced by its value in `combo`.
    Returns (resolved, reads_matrix, problem); problem is set when an expression is not a plain matrix
    reference or names a value the combination does not have."""
    if isinstance(val, list):
        out, reads = [], False
        for v in val:
            r, rd, p = resolve_matrix_value(v, combo)
            if p:
                return None, True, p
            out.append(r)
            reads = reads or rd
        return out, reads, None
    if isinstance(val, dict):
        out, reads = {}, False
        for k, v in val.items():
            r, rd, p = resolve_matrix_value(v, combo)
            if p:
                return None, True, p
            out[k] = r
            reads = reads or rd
        return out, reads, None
    if not isinstance(val, str):
        return val, False, None
    exprs = list(EXPR_RE.finditer(val))
    if not exprs:
        return val, False, None

    def lookup(expr: str):
        keys = matrix_ref_path(expr)
        if keys is None:
            return None, f"`${{{{{expr.strip()}}}}}` is not a `matrix.<axis>` reference"
        cur = combo
        for k in keys:
            if not isinstance(cur, dict) or k not in cur:
                return None, f"`${{{{{expr.strip()}}}}}` names no value in the job {json.dumps(combo, sort_keys=True)}"
            cur = cur[k]
        return cur, None

    if len(exprs) == 1 and exprs[0].group(0) == val.strip():
        v, p = lookup(exprs[0].group(1))
        return v, True, p
    parts, pos = [], 0
    for m in exprs:
        v, p = lookup(m.group(1))
        if p:
            return None, True, p
        if isinstance(v, (dict, list)):
            return None, True, f"`{m.group(0)}` is a list or mapping inside a longer string"
        parts.append(val[pos:m.start()])
        parts.append(str(v).lower() if isinstance(v, bool) else str(v))
        pos = m.end()
    parts.append(val[pos:])
    return "".join(parts), True, None


def runner_identity(val) -> str:
    """The runner pool a resolved `runs-on` selects: a job runs on a runner carrying all of its labels, so
    a label list is a set (order and case do not matter, a scalar is a one-label list), and a mapping is
    its `group` plus the set of its `labels`. Aliases of one image (`ubuntu-latest`, `ubuntu-24.04`) are
    different labels here: a known limit, they cannot be resolved statically."""
    group = ""
    labels = val
    if isinstance(val, dict):
        group = str(val.get("group") or "").strip().lower()
        labels = val.get("labels")
    if labels is None:
        labels = []
    elif not isinstance(labels, list):
        labels = [labels]
    return json.dumps([group, sorted({str(x).strip().lower() for x in labels})])


def check_matrix_one_job_per_runner(loc: str, job: dict, combos: list) -> list:
    """[no-shard]: a matrix of several jobs is allowed only when each job's resolved `runs-on` differs
    from every other job's: one job per runner, never several jobs on one runner doing parts of one
    job's work. Cross-compiling several targets on one runner is one job that loops over them."""
    if len(combos) <= 1:
        return []
    if job.get("uses") is not None:
        return [f"{loc}: [no-shard] a reusable-workflow call with a `strategy.matrix` of {len(combos)} jobs: "
                f"its runner is chosen in the called workflow, so it cannot be shown to run one job per runner; "
                f"call it once, or give each runner its own job"]
    runs_on = job.get("runs-on")
    resolved = {}
    reads_matrix = False
    for c in combos:
        val, reads, problem = resolve_matrix_value(runs_on, c)
        if problem:
            return [f"{loc}: [no-shard] cannot statically resolve `runs-on` for the {len(combos)} jobs of "
                    f"`strategy.matrix`: {problem}; write `runs-on` as literal labels or `${{{{ matrix.<axis> }}}}` "
                    f"(also `matrix.<axis>.<field>`, `matrix['<axis>']`) over listed values"]
        reads_matrix = reads_matrix or reads
        resolved.setdefault(runner_identity(val), []).append(c)
    if not reads_matrix:
        return [f"{loc}: [no-shard] `strategy.matrix` expands to {len(combos)} jobs on one fixed runner "
                f"`{json.dumps(runs_on)}`; NEVER split CI jobs or add matrix shards: do the work in one job "
                f"(loop over targets inside it)"]
    dups = [(k, cs) for k, cs in resolved.items() if len(cs) > 1]
    if dups:
        shown = "; ".join(f"`{k}` runs {len(cs)} jobs" for k, cs in dups)
        return [f"{loc}: [no-shard] `strategy.matrix` expands to {len(combos)} jobs, not one per runner "
                f"({shown}); NEVER split CI jobs or add matrix shards: do that work in one job"]
    return []


# A step a notarization allowance exempts from the step time limit: its whole `run:`, one line (YAML
# `>-` folding is the parser's, not ours), is a single `xcrun notarytool submit ... --wait`, every argument a plain word or a quoted
# `"$VAR"` / `"${VAR}"` (set in `env:`); no `;`, `&&`, `||`, pipe, substitution, redirection or second line.
# What a static check can guarantee is which step gets the long time limit, not what a script does in it.
NOTARY_ARG_RE = re.compile(r'[A-Za-z0-9_./:=@%+,-]+|"\$(?:[A-Za-z_]\w*|\{[A-Za-z_]\w*\})"')


def is_notary_submit_run(run) -> bool:
    if not isinstance(run, str):
        return False
    text = run.strip()
    if "\\" in text or "\n" in text or "\r" in text:
        return False  # one line: to wrap it, use YAML's own folding (`run: >-`)
    words = re.split(r"[ \t]+", text)
    if words[:3] != ["xcrun", "notarytool", "submit"] or len(words) < 5 or words[3].startswith("-"):
        return False  # `submit <file> ...`: the file first
    if "--wait" not in words[4:] or any(w in NOTARY_NO_SUBMIT_WORDS for w in words):
        return False
    return all(NOTARY_ARG_RE.fullmatch(w) for w in words[3:])


# Words that make `notarytool submit` print and exit without submitting.
NOTARY_NO_SUBMIT_WORDS = frozenset({"-h", "--help", "--version"})
# Environment that changes which program `xcrun notarytool` runs, or runs code before it: never set in the
# notarization step's own `env:`.
NOTARY_DENIED_ENV_RE = re.compile(
    r"^(?:PATH|BASH_ENV|ENV|DEVELOPER_DIR|TOOLCHAINS|SDKROOT|SHELLOPTS|BASHOPTS|IFS|PS4|CDPATH|"
    r"LD_\w*|DYLD_\w*|BASH_FUNC_\S*)$"
)


def notary_step_problems(st: dict, job: dict, wf_doc: dict, job_cond: str) -> list:
    """Why one of the job's notarization steps does not hold the release time limit to notarizing alone.

    What this guarantees: in a job with a notarization allowance, every step but the notarization steps has
    the usual step time limit, and each notarization step runs only under the condition that gives the job
    its longer limit and executes its one submit command as written. What it does not: what the job's
    other steps do to the machine (change `PATH`, select an Xcode, install tools) is not checked; putting
    something else in place of `xcrun` is forgery, which no static check of YAML can exhaust (review owns
    it); and the other steps' limits are each within the cap, not together within the usual job limit."""
    problems = []
    norm = lambda t: re.sub(r"\s+", "", t)
    step_if = str(st.get("if") or "").strip()
    if step_if.startswith("${{") and step_if.endswith("}}"):
        step_if = step_if[3:-2]
    if norm(strip_balanced_parens(step_if.strip())) != norm(job_cond):
        problems.append(f"its `if:` (`{st.get('if')}`) is not the condition that gives the job its longer limit "
                        f"(`{job_cond}`): write the same condition in both places")
    shell = st.get("shell")
    for scope in (job, wf_doc):
        d = scope.get("defaults") if isinstance(scope, dict) else None
        if shell is None and isinstance(d, dict) and isinstance(d.get("run"), dict):
            shell = d["run"].get("shell")
    if shell is not None and str(shell).strip() not in ("bash", "sh"):
        problems.append(f"it runs in `shell: {shell}`: leave `shell` unset, or use `bash` or `sh`")
    if st.get("continue-on-error") not in (None, False, "false"):
        problems.append("it sets `continue-on-error`: a failed notarization must fail the job")
    step_env = st.get("env")
    if step_env is None:
        step_env = {}
    elif not isinstance(step_env, dict):
        problems.append("its `env:` is not a literal mapping (an expression or list hides what it sets)")
        step_env = {}
    used = set(re.findall(r"\$\{?([A-Za-z_]\w*)", str(st.get("run"))))
    for k, v in step_env.items():
        if k not in used:
            problems.append(f"its `env:` sets `{k}`, which no argument of the command reads")
        elif str(v).strip() in NOTARY_NO_SUBMIT_WORDS:
            problems.append(f"its `env:` sets `{k}: {v}`")
    for k in step_env:
        if NOTARY_DENIED_ENV_RE.match(str(k)):
            problems.append(f"its `env:` sets `{k}`, which changes what `xcrun notarytool` runs")
    return problems


def git_ref_exists(repo_root: str, ref: str) -> bool:
    try:
        r = subprocess.run(
            ["git", "-C", repo_root, "show-ref", "--verify", "--quiet", ref],
            capture_output=True,
            timeout=5,
        )
        return r.returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def detect_default_branch(repo_root: str) -> str:
    """Detect default branch from trusted remote refs only (never local feature-branch HEAD)."""
    try:
        r = subprocess.run(
            ["git", "-C", repo_root, "symbolic-ref", "--short", "refs/remotes/origin/HEAD"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if r.returncode == 0:
            ref = r.stdout.strip()
            if ref.startswith("origin/"):
                ref = ref[len("origin/") :]
            if ref:
                return ref
    except (OSError, subprocess.SubprocessError):
        pass
    has_main = git_ref_exists(repo_root, "refs/remotes/origin/main")
    has_master = git_ref_exists(repo_root, "refs/remotes/origin/master")
    if has_master and not has_main:
        return "master"
    return "main"


def glob_matches_branch(branch: str, pattern: str) -> bool:
    if pattern in ("*", "**"):
        return True
    # GitHub Actions '**' matches across '/', '*' matches within a segment
    regex = "^"
    i = 0
    n = len(pattern)
    while i < n:
        if pattern[i : i + 2] == "**":
            regex += ".*"
            i += 2
        elif pattern[i] == "*":
            regex += "[^/]*"
            i += 1
        elif pattern[i] == "?":
            regex += "[^/]"
            i += 1
        else:
            regex += re.escape(pattern[i])
            i += 1
    regex += "$"
    return bool(re.match(regex, branch))


def branch_list_matches(branch: str, patterns) -> bool:
    matched = False
    for pat in patterns:
        if not isinstance(pat, str):
            continue
        if pat.startswith("!"):
            if glob_matches_branch(branch, pat[1:]):
                matched = False
        else:
            if glob_matches_branch(branch, pat):
                matched = True
    return matched


def as_str_list(val):
    if val is None:
        return []
    if isinstance(val, list):
        return [str(x) for x in val if x is not None]
    return [str(val)]


def parse_on_triggers(on_node, default_branch: str):
    """Return (has_pull_request, push_covers_default_branch) from parsed 'on' AST."""
    if on_node is None:
        return False, False
    if isinstance(on_node, str):
        ev = on_node.strip()
        return ev in ("pull_request", "pull_request_target"), ev == "push"
    if isinstance(on_node, list):
        evs = {str(x).strip() for x in on_node if x is not None}
        return bool(evs & {"pull_request", "pull_request_target"}), "push" in evs
    if not isinstance(on_node, dict):
        return False, False

    has_pr = "pull_request" in on_node or "pull_request_target" in on_node
    if "push" not in on_node:
        return has_pr, False

    push_cfg = on_node["push"]
    if push_cfg is None:
        return has_pr, True
    if not isinstance(push_cfg, dict) or len(push_cfg) == 0:
        return has_pr, True

    has_branches = "branches" in push_cfg
    has_branches_ignore = "branches-ignore" in push_cfg
    has_tags = "tags" in push_cfg or "tags-ignore" in push_cfg

    if has_branches:
        pats = as_str_list(push_cfg.get("branches"))
        return has_pr, branch_list_matches(default_branch, pats)

    if has_tags and not has_branches_ignore:
        return has_pr, False

    if has_branches_ignore:
        ign = as_str_list(push_cfg.get("branches-ignore"))
        return has_pr, (not branch_list_matches(default_branch, ign))

    # push with only e.g. paths: / paths-ignore:
    return has_pr, True


def is_active_pr_cfg(cfg) -> bool:
    """A pull_request(_target) trigger is active unless it only fires on `types: [closed]`."""
    if not isinstance(cfg, dict) or "types" not in cfg:
        return True
    types = {t.strip() for t in as_str_list(cfg.get("types"))}
    return not (types and types <= {"closed"})


def needs_concurrency(on_node) -> bool:
    """True when the workflow fires on an active pull_request/pull_request_target or a
    non-tag-only push (workflow_call/workflow_dispatch/schedule/tag-only push/closed-only PR are exempt)."""
    if on_node is None:
        return False
    if isinstance(on_node, str):
        return on_node.strip() in ("pull_request", "pull_request_target", "push")
    if isinstance(on_node, list):
        evs = {str(x).strip() for x in on_node if x is not None}
        return bool(evs & {"pull_request", "pull_request_target", "push"})
    if not isinstance(on_node, dict):
        return False
    for ev in ("pull_request", "pull_request_target"):
        if ev in on_node and is_active_pr_cfg(on_node[ev]):
            return True
    if "push" in on_node:
        push_cfg = on_node["push"]
        if not isinstance(push_cfg, dict) or not push_cfg:
            return True
        has_branch_filter = "branches" in push_cfg or "branches-ignore" in push_cfg
        has_tags = "tags" in push_cfg or "tags-ignore" in push_cfg
        if has_branch_filter or not has_tags:
            return True
    return False


def has_active_pr(on_node) -> bool:
    if isinstance(on_node, str):
        return on_node.strip() in ("pull_request", "pull_request_target")
    if isinstance(on_node, list):
        return bool({str(x).strip() for x in on_node if x is not None} & {"pull_request", "pull_request_target"})
    if isinstance(on_node, dict):
        return any(ev in on_node and is_active_pr_cfg(on_node[ev]) for ev in ("pull_request", "pull_request_target"))
    return False


def unwrap_expr(val) -> str:
    s = "" if val is None else str(val).strip()
    m = TIMEOUT_EXPR_RE.match(s)
    return strip_balanced_parens(m.group(1)) if m else s


def is_safe_main_cancel(val, default_branch: str) -> bool:
    """`cancel-in-progress` values that never cancel a default-branch push run."""
    raw = "" if val is None else str(val).strip()
    if raw.lower() == "false":
        return True
    if not TIMEOUT_EXPR_RE.match(raw):
        return False
    inner = re.sub(r"\s+", " ", unwrap_expr(raw))
    q = r"""['"]"""
    br = re.escape(default_branch)
    safe = (
        rf"^github\.ref != {q}refs/heads/{br}{q}$",
        rf"^{q}refs/heads/{br}{q} != github\.ref$",
        rf"^github\.ref_name != {q}{br}{q}$",
        rf"^github\.event_name == {q}pull_request(?:_target)?{q}$",
        r"^false$",
    )
    if any(re.match(rx, inner) for rx in safe):
        return True
    # `<cond> && github.ref != 'refs/heads/<default>'` is still false on the default branch.
    if "||" in inner:
        return False
    atoms = [strip_balanced_parens(a) for a in inner.split("&&")]
    return len(atoms) > 1 and any(re.match(rx, a) for rx in safe[:4] for a in atoms)


def flatten_strings(node):
    if isinstance(node, str):
        yield node
    elif isinstance(node, list):
        for x in node:
            yield from flatten_strings(x)
    elif isinstance(node, dict):
        for k, v in node.items():
            yield str(k)
            yield from flatten_strings(v)


MATRIX_FIELD_RE = re.compile(r"\bmatrix\.([A-Za-z_][\w-]*)")


def job_may_run_on_macos(job: dict) -> bool:
    runs_on = " ".join(flatten_strings(job.get("runs-on")))
    if "macos" in runs_on.lower():
        return True
    if "${{" not in runs_on:
        return False
    strategy = job.get("strategy")
    matrix = strategy.get("matrix") if isinstance(strategy, dict) else None
    fields = set(MATRIX_FIELD_RE.findall(runs_on))
    exprs = re.findall(r"\$\{\{(.*?)\}\}", runs_on, re.DOTALL)
    only_matrix = fields and all(
        re.fullmatch(r"\s*matrix\.[A-Za-z_][\w-]*\s*", e) for e in exprs
    )
    if only_matrix and isinstance(matrix, dict):
        # `runs-on: ${{ matrix.os }}`: only the values of the referenced fields can pick the runner.
        values = []
        for f in fields:
            values.extend(flatten_strings(matrix.get(f)))
            for inc in matrix.get("include") or []:
                if isinstance(inc, dict):
                    values.extend(flatten_strings(inc.get(f)))
        if isinstance(matrix.get(next(iter(fields))), str) and len(fields) == 1:
            return True  # `os: ${{ fromJSON(...) }}`: not statically known
        return any("macos" in v.lower() for v in values)
    return any("macos" in s.lower() for s in flatten_strings(matrix))


IMAGE_VERSION_RE = re.compile(r"\bImageVersion\b")
ENV_IMAGE_VERSION_RE = re.compile(r"\benv\s*(?:\.\s*ImageVersion\b|\[\s*['\"]ImageVersion['\"]\s*\])")
HEAVY_CACHE_SUBSTRINGS = ("pion-cas", ".cache/pion", "ms-playwright", "mbc-store", "PION_CACHE_DIR")


SHELL_ASSIGN_RE = re.compile(
    r"""(?:^|[\s;&|(`{])(?:export\s+|local\s+|readonly\s+|declare\s+(?:-\w+\s+)*)?([A-Za-z_]\w*)=("(?:[^"\\]|\\.)*"|'[^']*'|\$\((?:[^()]|\([^()]*\))*\)|[^\s;&|]*)"""
)
HEREDOC_RE = re.compile(r"<<-?\s*(['\"]?)([A-Za-z_]\w*)\1")
GITHUB_FILE_RE = re.compile(r"GITHUB_(?:ENV|OUTPUT)")


def github_file_writes(code: str):
    """Yield (text, target) for every shell text that is appended to `$GITHUB_ENV`/`$GITHUB_OUTPUT`:
    a redirecting line itself, plus the body of a heredoc whose command redirects into one."""
    lines = code.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        hd = HEREDOC_RE.search(line)
        target = GITHUB_FILE_RE.search(line)
        if hd:
            body = []
            j = i + 1
            while j < len(lines) and lines[j].strip() != hd.group(2):
                body.append(lines[j])
                j += 1
            if target:
                yield "\n".join([line] + body), target.group(0)
            i = j + 1
            continue
        if target:
            yield line, target.group(0)
        i += 1


def image_version_tainted_vars(code: str):
    tainted = set()
    changed = True
    while changed:
        changed = False
        for line in code.splitlines():
            for m in SHELL_ASSIGN_RE.finditer(line):
                rhs = m.group(2)
                if m.group(1) not in tainted and (
                    IMAGE_VERSION_RE.search(rhs) or any(re.search(rf"\$\{{?{v}\b", rhs) for v in tainted)
                ):
                    tainted.add(m.group(1))
                    changed = True
    return tainted


def writes_image_version(code: str, target_prefix: str = "GITHUB_") -> bool:
    tainted = image_version_tainted_vars(code)
    for text, target in github_file_writes(code):
        if not target.startswith(target_prefix):
            continue
        if IMAGE_VERSION_RE.search(text) or any(re.search(rf"\$\{{?{v}\b", text) for v in tainted):
            return True
    return False


def run_exports_image_version(code: str) -> bool:
    """True when a shell step writes `ImageVersion` (directly, via a variable assigned from it, or in a
    heredoc) to `$GITHUB_ENV`/`$GITHUB_OUTPUT`; merely testing whether it is set is fine."""
    return writes_image_version(code)


def run_defines_env_image_version(code: str) -> bool:
    """True when a step appends an `ImageVersion=...` entry to `$GITHUB_ENV` (so later
    `${{ env.ImageVersion }}` is defined)."""
    for text, target in github_file_writes(code):
        if target == "GITHUB_ENV" and re.search(r"(?:^|[\s\"'])ImageVersion=", text, re.MULTILINE):
            return True
    return False


def is_heavy_cache_path(path_val) -> bool:
    for line in str(path_val or "").splitlines():
        p = line.strip().replace("\\", "/")
        if not p or p.startswith("!"):
            continue
        if any(s in p for s in HEAVY_CACHE_SUBSTRINGS):
            return True
        if any(seg == "target" for seg in p.split("/")):
            return True
    return False


def has_default_branch_guard(if_val, default_branch: str) -> bool:
    s = re.sub(r"\s+", " ", unwrap_expr(if_val))
    if not s:
        return False
    q = r"""['"]"""
    br = re.escape(default_branch)
    guards = (
        rf"github\.ref == {q}refs/heads/{br}{q}",
        rf"{q}refs/heads/{br}{q} == github\.ref",
    )
    # The guard must be a top-level `&&` conjunct, so `guard || x` cannot bypass it.
    if "||" in s:
        return False
    atoms = [strip_balanced_parens(a) for a in s.split("&&")]
    return any(re.fullmatch(g, a) for g in guards for a in atoms)


# ---------------------------------------------------------------------------
# [cache-parity]: every `setup-pion` restore must be able to hit what some job saves.
# ---------------------------------------------------------------------------

# Mirrors `.github/actions/setup-pion/action.yml` (`prefix` default) and `setup-pion-ci.py` `token()`.
SETUP_PION_DEFAULT_PREFIX = "pion"
SETUP_PION_TOKEN_RE = re.compile(r"[^A-Za-z0-9._-]+")


def is_setup_pion_uses(uses: str) -> bool:
    return "/.github/actions/setup-pion@" in uses or uses.rstrip("/") == "./.github/actions/setup-pion"


def setup_pion_token(val: str) -> str:
    return SETUP_PION_TOKEN_RE.sub("-", val).strip("-") or "none"


def setup_pion_input(w: dict, name: str, default: str):
    """A setup-pion input as the action resolves it; None when it is an expression (not static)."""
    raw = w.get(name)
    val = "" if raw is None else str(raw).strip()
    if "${{" in val:
        return None
    return setup_pion_token(val or default)


def normalize_runs_on(val):
    """A job's `runs-on` as a sorted label tuple; None when it cannot be resolved statically
    (expressions, matrices, `group:`/`labels:` mappings, missing)."""
    if isinstance(val, (str, int, float)):
        labels = [str(val).strip()]
    elif isinstance(val, list) and val and all(isinstance(v, (str, int, float)) for v in val):
        labels = [str(v).strip() for v in val]
    else:
        return None
    if any(not lab or "${{" in lab for lab in labels):
        return None
    return tuple(sorted(set(labels)))


def show_runs_on(labels) -> str:
    return labels[0] if len(labels) == 1 else "[" + ", ".join(labels) + "]"


def setup_pion_cache_compatible(saver_runs_on, reader_runs_on) -> bool:
    """Can a `setup-pion` restore on `reader_runs_on` hit a CAS entry saved on `saver_runs_on`?

    This mirrors what `setup-pion-ci.py` (and `pionc cache key`) put into the CAS key TODAY:
    `os_arch` plus `cc_abi` (the host C toolchain fingerprint), both of which only static runner
    labels pin, so the answer is "the same normalized label set" (`ubuntu-latest` and `ubuntu-24.04`
    resolve to different images and compilers over time). When the upstream key derivation drops or
    narrows `cc_abi`, relax this function in the SAME pull request (e.g. to "same os/arch"); nothing
    else in [cache-parity] depends on how the key is derived.
    """
    return saver_runs_on == reader_runs_on


def collect_setup_pion_cache_users(job_loc: str, job_id: str, job: dict, steps):
    """Return (restores, savers) of one job's `setup-pion` steps.

    restores: (prefix, slot, runs_on) per static `mode: restore` step that no later `mode: save` (before
    the next restore) saves. savers: (prefix, slot, runs_on) per restore that is saved. `mode: save`
    reuses the keys the latest restore exported, so a save belongs to the restore before it. Any field
    is None when it is not statically known (expressions); such entries never produce a finding.
    """
    runs_on = normalize_runs_on(job.get("runs-on"))
    restores, savers = [], []
    pending = None  # the latest restore not yet saved
    for st in steps:
        if not isinstance(st, dict) or not is_setup_pion_uses(str(st.get("uses") or "").strip()):
            continue
        w = st.get("with") if isinstance(st.get("with"), dict) else {}
        mode = str(w.get("mode") or "").strip()
        here = (
            setup_pion_input(w, "prefix", SETUP_PION_DEFAULT_PREFIX),
            setup_pion_input(w, "slot", job_id),
            runs_on,
        )
        if "${{" in mode:
            # Either mode at run time: it may save the pending restore or restore+save its own slot.
            if pending is not None:
                savers.append(pending)
            savers.append(here)
            pending = None
        elif mode == "restore":
            if pending is not None:
                restores.append(pending)
            pending = here
        elif mode == "save" and pending is not None:
            savers.append(pending)
            pending = None
    if pending is not None:
        restores.append(pending)
    return (
        [(job_loc,) + r for r in restores if r[0] is not None and r[1] is not None],
        [(job_loc,) + s for s in savers],
    )


def check_cache_parity(restores, savers):
    errors = []
    seen = set()
    for loc, prefix, slot, runs_on in restores:
        what = f"setup-pion slot '{slot}'" + ("" if prefix == SETUP_PION_DEFAULT_PREFIX else f" (prefix '{prefix}')")
        matching = [
            s for s in savers if (s[1] is None or s[1] == prefix) and (s[2] is None or s[2] == slot)
        ]
        if not matching:
            msg = (
                f"{loc}: [cache-parity] restores {what}, but no job in this repository saves it "
                f"(a `mode: save` step after a `mode: restore` with the same prefix/slot): the restore can never "
                f"hit; save that slot from a default-branch job on the same runner label, or drop the restore"
            )
        elif runs_on is None or any(s[3] is None for s in matching):
            continue  # runner not statically known on one side: zero false positives
        elif not any(setup_pion_cache_compatible(s[3], runs_on) for s in matching):
            exact = [s for s in matching if s[1] == prefix and s[2] == slot] or matching
            labels = sorted({show_runs_on(s[3]) for s in exact})
            locs = ", ".join(sorted({s[0] for s in exact}))
            msg = (
                f"{loc}: [cache-parity] restores {what} on '{show_runs_on(runs_on)}', but it is saved only on "
                f"{' / '.join(repr(lab) for lab in labels)} ({locs}): the current setup-pion CAS key carries os/arch "
                f"and the host C toolchain fingerprint, so this restore can never hit; run it on the saver's "
                f"runner label"
            )
        else:
            continue
        if msg not in seen:
            seen.add(msg)
            errors.append(msg)
    return errors


UNTRUSTED_TRIGGERS = ("pull_request", "pull_request_target", "merge_group")


def runs_untrusted_code(on_node) -> bool:
    if isinstance(on_node, str):
        return on_node in UNTRUSTED_TRIGGERS
    if isinstance(on_node, list):
        return any(str(t) in UNTRUSTED_TRIGGERS for t in on_node)
    if isinstance(on_node, dict):
        return any(k in UNTRUSTED_TRIGGERS for k in on_node)
    return False


def read_only_permissions(perms) -> bool:
    """An explicit mapping whose every value is `read` or `none` (no string forms, no write)."""
    return isinstance(perms, dict) and all(str(v).strip() in ("read", "none") for v in perms.values())


def write_job_pin(doc: dict, job_id: str) -> str:
    """sha256 of the canonical JSON (sorted keys, compact, UTF-8) of the job as parsed (anchors
    expanded) together with the workflow's top-level `env` and `defaults.run` (absent: {}), which
    change what the job runs without a change to the job itself."""
    import hashlib
    import json

    top_defaults = doc.get("defaults") if isinstance(doc.get("defaults"), dict) else {}
    body = {
        "job": (doc.get("jobs") or {}).get(job_id),
        "workflow_env": doc.get("env") if doc.get("env") is not None else {},
        "workflow_defaults_run": top_defaults.get("run") if top_defaults.get("run") is not None else {},
    }
    canon = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(canon).hexdigest()


def check_workflow_file(
    wf_path: str,
    allow_legacy_shards: dict,
    default_branch: str = "main",
    allow_notarize_timeouts=None,
    max_timeout: int = 3,
    require_timing: bool = True,
    forbid_pr_cache_save: bool = False,
    setup_pion_cache_users=None,
    write_job_pins=None,
):
    """Check one workflow file. `setup_pion_cache_users`, when a `(restores, savers)` pair of lists,
    collects this file's `setup-pion` restores/savers for the repository-level [cache-parity] rule."""
    if allow_notarize_timeouts is None:
        allow_notarize_timeouts = set()
    errors = []
    wf_name = os.path.basename(wf_path)
    wf_parent = os.path.dirname(os.path.abspath(wf_path))
    repo_root = (
        os.path.dirname(os.path.dirname(wf_parent))
        if os.path.basename(wf_parent) == "workflows" and os.path.basename(os.path.dirname(wf_parent)) == ".github"
        else None
    )
    try:
        with open(wf_path, "r", encoding="utf-8") as f:
            content = f.read()
    except OSError as e:
        return [f"{wf_name}: failed to read workflow: {e}"]

    try:
        doc = parse_yaml(content)
    except YamlParseError as e:
        return [f"{wf_name}: YAML parse error (fail-closed): {e}"]
    duplicate_keys = list(_DUP_SINK)

    if not isinstance(doc, dict):
        return [f"{wf_name}: workflow root must be a YAML mapping (fail-closed)"]

    jobs = doc.get("jobs")
    if not isinstance(jobs, dict) or not jobs:
        return [f"{wf_name}: no parseable 'jobs:' mapping found (fail-closed)"]

    # Rule (d): cache warming on default-branch push for Pion workflows with pull_request
    on_node = doc.get("on")
    has_pr, push_ok = parse_on_triggers(on_node, default_branch)
    uses_pion = ast_contains_pion_ref(doc)
    if uses_pion and has_pr and not push_ok:
        errors.append(
            f"{wf_name}: [cache-warm] workflow references pion/pionc/PION_CACHE_DIR and "
            f"triggers on pull_request, so it MUST also trigger on push to default branch "
            f"`{default_branch}` (e.g. `push: branches: [{default_branch}]`) to prevent PR cache starvation"
        )

    # Rule (f): top-level concurrency for PR / branch-push workflows
    conc = doc.get("concurrency")
    if needs_concurrency(on_node):
        if not isinstance(conc, dict):
            errors.append(
                f"{wf_name}: [concurrency] workflow triggers on pull_request or branch push, so it MUST "
                f"define a top-level `concurrency:` mapping with a non-empty `group:` and an explicit "
                f"`cancel-in-progress:` (e.g. `${{{{ github.ref != 'refs/heads/{default_branch}' }}}}`)"
            )
        else:
            grp = conc.get("group")
            if grp is None or not str(grp).strip():
                errors.append(f"{wf_name}: [concurrency] top-level `concurrency.group` must be non-empty")
            if "cancel-in-progress" not in conc or conc.get("cancel-in-progress") is None:
                errors.append(
                    f"{wf_name}: [concurrency] top-level `concurrency` must set `cancel-in-progress:` explicitly"
                )
    # Rule (g): never cancel default-branch push runs (that starves the default-branch cache)
    if push_ok and isinstance(conc, dict) and conc.get("cancel-in-progress") is not None:
        cip = conc.get("cancel-in-progress")
        if not is_safe_main_cancel(cip, default_branch):
            errors.append(
                f"{wf_name}: [concurrency-main] push covers default branch `{default_branch}` but "
                f"`cancel-in-progress: {cip}` can cancel default-branch runs (back-to-back merges then never "
                f"save warm caches); use `${{{{ github.ref != 'refs/heads/{default_branch}' }}}}` or `false`"
            )

    pr_active = has_active_pr(on_node)
    wf_env = doc.get("env") if isinstance(doc.get("env"), dict) else {}
    pins = (write_job_pins or {}).get(wf_name, {}) if write_job_pins is not None else {}
    isolate = write_job_pins is not None and runs_untrusted_code(on_node)
    if isolate:
        if duplicate_keys:
            errors.append(f"{wf_name}: [write-isolation] duplicate mapping keys ({', '.join(duplicate_keys[:3])}): "
                          f"GitHub would read another value than this check")
        if not read_only_permissions(doc.get("permissions")):
            errors.append(f"{wf_name}: [write-isolation] a workflow that runs unmerged code must declare top-level "
                          f"`permissions:` explicitly as a mapping of read/none values (got {doc.get('permissions')!r})")
    for pj, want in pins.items():
        if pj not in jobs:
            errors.append(f"{wf_name}:{pj}: [write-isolation] pinned write job does not exist")
            continue
        got = write_job_pin(doc, pj)
        if got != want:
            errors.append(f"{wf_name}:{pj}: [write-isolation] the pinned write job (or the workflow's top-level env / "
                          f"defaults.run) changed: pin is now {got}; update `--isolate-write-jobs {wf_name}:{pj}=<pin>` "
                          f"only after reviewing the change as a supply-chain change")

    for job_id, job in jobs.items():
        loc = f"{wf_name}:{job_id}"
        if not isinstance(job, dict):
            errors.append(f"{loc}: job definition must be a mapping (fail-closed)")
            continue

        # Rule (c) part 1: job name suffix check applies to ALL jobs including reusable `uses:` calls
        if FORBIDDEN_JOB_SUFFIX_RE.search(job_id):
            errors.append(
                f"{loc}: [no-shard] forbidden sharded job name `{job_id}`; NEVER split CI jobs "
                f"into `-shard-N`/`-part-N`/`-split-N`"
            )

        # Rule (c) part 2: strategy.matrix sharding check (top-level keys + matrix.include + total cap)
        strategy = job.get("strategy")
        if isinstance(strategy, dict):
            matrix = strategy.get("matrix")
            if matrix is not None:
                legacy_key = f"{wf_name}:{job_id}"
                max_legacy = allow_legacy_shards.get(legacy_key)
                combos, why = expand_matrix_combos(matrix)
                if combos is None:
                    errors.append(
                        f"{loc}: [no-shard] `strategy.matrix` {why}, so its jobs cannot be counted"
                        + (f" against the legacy cap of {max_legacy}" if max_legacy is not None
                           else " or shown to run one per runner")
                        + "; list its values in the workflow"
                    )
                elif max_legacy is not None:
                    if len(combos) > max_legacy:
                        errors.append(
                            f"{loc}: [no-shard] legacy shard matrix expands to {len(combos)} total "
                            f"jobs, exceeding allowlist cap of {max_legacy}"
                        )
                else:
                    errors.extend(check_matrix_one_job_per_runner(loc, job, combos))
            if isinstance(matrix, dict):
                for mk in matrix.keys():
                    if mk.lower() in FORBIDDEN_MATRIX_KEYS and allow_legacy_shards.get(f"{wf_name}:{job_id}") is None:
                        errors.append(
                            f"{loc}: [no-shard] forbidden `strategy.matrix.{mk}` key; NEVER "
                            f"split CI jobs or add matrix shards — optimize inside the "
                            f"existing single job"
                        )
                inc = matrix.get("include")
                if isinstance(inc, list):
                    for item in inc:
                        if isinstance(item, dict):
                            for ik in item.keys():
                                if ik.lower() in FORBIDDEN_MATRIX_KEYS:
                                    errors.append(
                                        f"{loc}: [no-shard] forbidden `strategy.matrix.include.{ik}` "
                                        f"key; NEVER add matrix shards via `include`"
                                    )

        if isolate and job_id not in pins and "permissions" in job and not read_only_permissions(job["permissions"]):
            errors.append(f"{loc}: [write-isolation] `permissions: {job['permissions']!r}` in a workflow that runs "
                          f"unmerged code; only a pinned job (--isolate-write-jobs) may hold anything but read/none")

        # Reusable workflow calls skip runner-step/timeout checks
        if "uses" in job and job["uses"] is not None:
            continue

        steps = job.get("steps")
        if not isinstance(steps, list) or not steps:
            errors.append(f"{loc}: [timing] job has no steps")
            steps = []


        # A step's `timeout-minutes` is whole minutes: the runner casts it to Int32 (actions/runner
        # PipelineTemplateConverter.ConvertToStepTimeout), so 0.5 becomes 0, i.e. no limit at all.
        # Guaranteed for literals and for an expression that is a single number constant
        # (`${{ 1.5 }}`); any other expression is evaluated only at run time and not checked here.
        for sidx, st in enumerate(steps):
            if isinstance(st, dict) and st.get("timeout-minutes") is not None:
                stm = str(st.get("timeout-minutes")).strip()
                em = TIMEOUT_EXPR_RE.match(stm)
                const = re.fullmatch(r"\s*([-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?)\s*", em.group(1)) if em else None
                if const:
                    try:
                        v = float(const.group(1))
                    except ValueError:
                        v = 0.5
                    stm_ok = v.is_integer() and v >= 1
                else:
                    stm_ok = bool(em) or bool(re.fullmatch(r"[1-9]\d*", stm))
                if not stm_ok:
                    errors.append(
                        f"{loc}: [timeout] step {sidx} `timeout-minutes: {stm}` is not a whole number of minutes "
                        f"(the runner truncates it: 0.5 means no limit)"
                    )

        if setup_pion_cache_users is not None:
            job_restores, job_savers = collect_setup_pion_cache_users(loc, job_id, job, steps)
            setup_pion_cache_users[0].extend(job_restores)
            setup_pion_cache_users[1].extend(job_savers)

        # Rule (a): timeout-minutes
        tm_raw = job.get("timeout-minutes")
        tm = "" if tm_raw is None else str(tm_raw).strip()
        if not tm:
            errors.append(
                f"{loc}: [timeout] missing required `timeout-minutes` (must be <= {max_timeout})"
            )
        elif re.fullmatch(r"-?\d+", tm):
            val = int(tm)
            if val < 1 or val > max_timeout:
                errors.append(
                    f"{loc}: [timeout] `timeout-minutes: {val}` exceeds hard cap of {max_timeout} minutes"
                )
        elif TIMEOUT_EXPR_RE.match(tm):
            if loc not in allow_notarize_timeouts:
                errors.append(
                    f"{loc}: [timeout] expression `timeout-minutes: {tm}` requires explicit "
                    f"`--allow-notarize-timeout {loc}`; all normal jobs must use integer <= {max_timeout}"
                )
            else:
                if not is_valid_timeout_expr(tm, max_timeout):
                    errors.append(
                        f"{loc}: [timeout] expression `timeout-minutes: {tm}` MUST only use "
                        f"tag/workflow_dispatch predicates combined with `||`, followed by "
                        f"`&& <N> || <M>` with M <= {max_timeout}"
                    )
                # The notarization steps are the tag/dispatch-gated steps that are each a single `xcrun notarytool
                # submit ... --wait` (an app, then the DMG built from the stapled app, is two); every other step
                # of the job keeps its own `timeout-minutes <= max`.
                notary_steps = [
                    idx for idx, st in enumerate(steps, 1)
                    if isinstance(st, dict) and is_release_gated_if(st.get("if")) and is_notary_submit_run(st.get("run"))
                ]
                if not notary_steps:
                    errors.append(
                        f"{loc}: [timeout] `--allow-notarize-timeout {loc}` needs a tag/workflow_dispatch-gated "
                        f"step whose whole `run:` is `xcrun notarytool submit <file> ... --wait` (arguments plain words "
                        f"or \"$VAR\" from `env:`; no `;`, `&&`, `|`, `$(...)`, redirection or second command); found "
                        f"none. Sign, package and staple in steps of their own (docs/ci-template.md)"
                    )
                elif is_valid_timeout_expr(tm, max_timeout):
                    inner = strip_balanced_parens(TIMEOUT_EXPR_RE.match(tm).group(1))
                    lhs = strip_balanced_parens(TIMEOUT_FALLBACK_END_RE.match(inner).group(1))
                    job_cond = strip_balanced_parens(TIMEOUT_COND_AND_N_RE.match(lhs).group(1))
                    for idx in notary_steps:
                        for why in notary_step_problems(steps[idx - 1], job, doc, job_cond):
                            errors.append(f"{loc}: [timeout] notarization step {idx} of `--allow-notarize-timeout {loc}`: {why}")
                middle_steps = steps[1:-1] if len(steps) >= 3 else []
                if not any(
                    isinstance(st, dict) and isinstance(st.get("run"), str) and st.get("run").strip()
                    and not is_release_gated_if(st.get("if"))
                    for st in middle_steps
                ):
                    errors.append(
                        f"{loc}: [timeout] notarization-allowed job must have at least one "
                        f"build/test `run:` step with explicit `timeout-minutes <= {max_timeout}`"
                    )
                for st_idx, st in enumerate(steps, 1):
                    if st_idx in notary_steps or not isinstance(st, dict):
                        continue
                    if not is_step_timeout_le_max(st, max_timeout):
                        st_name = st.get("name") or st.get("uses") or f"step {st_idx}"
                        errors.append(
                            f"{loc}: [timeout] step `{st_name}` of a notarization-allowed job MUST "
                            f"explicitly set integer `timeout-minutes <= {max_timeout}` (only a notarization "
                            f"step may wait longer)"
                        )
        else:
            errors.append(
                f"{loc}: [timeout] invalid `timeout-minutes: {tm}` (expected integer <= {max_timeout})"
            )

        # Rule (b): JOB_START_EPOCH first step (no skipping `if:`) & if: always() + CI duration > 60s last step
        if steps and require_timing:
            first_step = steps[0] if isinstance(steps[0], dict) else {}
            first_if = first_step.get("if")
            if first_if is not None and not is_always_if(first_if):
                errors.append(
                    f"{loc}: [timing] first step must not set a conditional `if:` (`{first_if}`) "
                    f"that can skip recording `JOB_START_EPOCH`"
                )
            first_run = strip_shell_comments(str(first_step.get("run") or ""))
            if "JOB_START_EPOCH" not in first_run:
                errors.append(
                    f"{loc}: [timing] first step must record `JOB_START_EPOCH` in executable shell code"
                )
            last_step = steps[-1] if isinstance(steps[-1], dict) else {}
            if not is_always_if(last_step.get("if")):
                errors.append(
                    f"{loc}: [timing] last step must set `if: always()` so duration warnings "
                    f"still run on failure"
                )
            last_run = strip_shell_comments(str(last_step.get("run") or ""))
            if "CI duration > 60s" not in last_run:
                errors.append(
                    f"{loc}: [timing] last step must emit `::warning title=CI duration > 60s::...` "
                    f"in executable shell code"
                )

        # Rule (e): known pitfalls in steps
        job_macos = job_may_run_on_macos(job)
        job_env = job.get("env") if isinstance(job.get("env"), dict) else {}
        env_image_version_set = False  # an earlier step appended ImageVersion=... to $GITHUB_ENV
        for idx, st in enumerate(steps, 1):
            if not isinstance(st, dict):
                continue
            uses = str(st.get("uses") or "").strip()
            st_env = st.get("env") if isinstance(st.get("env"), dict) else {}
            if uses.startswith("actions/cache"):
                w = st.get("with") if isinstance(st.get("with"), dict) else {}
                key_text = "\n".join(
                    str(w.get(k)) for k in ("key", "restore-keys") if w.get(k) is not None
                )
                if job_macos and IMAGE_VERSION_RE.search(key_text):
                    errors.append(
                        f"{loc}: [macos-image-version] step {idx} (`{uses}`) puts `ImageVersion` in a macOS "
                        f"cache key; hosted macOS pools rotate two images so the key keeps missing — hash "
                        f"`clang --version` + `xcrun --show-sdk-version` instead"
                    )
                if (
                    ENV_IMAGE_VERSION_RE.search(key_text)
                    and not env_image_version_set
                    and not any("ImageVersion" in e for e in (wf_env, job_env, st_env))
                ):
                    errors.append(
                        f"{loc}: [empty-env-image-version] step {idx} (`{uses}`) reads `env.ImageVersion` "
                        f"in its cache key, but the `env` expression context only sees workflow/job/step "
                        f"`env:` (not runner OS variables), so it silently expands to an empty string"
                    )
                is_saver = uses.startswith("actions/cache@") or uses.startswith("actions/cache/save@")
                if (
                    forbid_pr_cache_save
                    and pr_active
                    and is_saver
                    and is_heavy_cache_path(w.get("path"))
                    and not has_default_branch_guard(st.get("if"), default_branch)
                    and not has_default_branch_guard(job.get("if"), default_branch)
                ):
                    errors.append(
                        f"{loc}: [pr-cache-save] step {idx} (`{uses}`) can save a heavy build cache "
                        f"from pull_request runs (evicting default-branch caches); split into "
                        f"`actions/cache/restore` + `actions/cache/save` with "
                        f"`if: github.ref == 'refs/heads/{default_branch}'`"
                    )
            if forbid_pr_cache_save and pr_active and is_setup_pion_uses(uses):
                w = st.get("with") if isinstance(st.get("with"), dict) else {}
                # Anything but an explicit false (an expression included) may save from PRs.
                save_on_pr = str(w.get("save-on-pr") or "").strip().lower()
                if (
                    save_on_pr not in ("", "false", "0", "no", "off")
                    and not has_default_branch_guard(st.get("if"), default_branch)
                    and not has_default_branch_guard(job.get("if"), default_branch)
                ):
                    errors.append(
                        f"{loc}: [pr-cache-save] step {idx} (`{uses}`) sets `save-on-pr: {w.get('save-on-pr')}`, "
                        f"so pull_request runs save the Pion CAS/git caches (evicting default-branch caches); "
                        f"drop `save-on-pr` or guard the step with `if: github.ref == 'refs/heads/{default_branch}'`"
                    )
            if forbid_pr_cache_save and pr_active and uses.startswith("msys2/setup-msys2@"):
                w = st.get("with") if isinstance(st.get("with"), dict) else {}
                # setup-msys2 defaults to `cache: true` and saves its pacman package cache from every
                # run whose package set differs (one ~80-180 MB entry per PR ref); only an explicit
                # false or a default-branch-guarded value keeps pull_request runs from saving.
                cache_val = w.get("cache")
                if (
                    str(cache_val if cache_val is not None else "").strip().lower() != "false"
                    and not has_default_branch_guard(cache_val, default_branch)
                    and not has_default_branch_guard(st.get("if"), default_branch)
                    and not has_default_branch_guard(job.get("if"), default_branch)
                ):
                    shown = "omitted (defaults to true)" if cache_val is None else f"`cache: {cache_val}`"
                    errors.append(
                        f"{loc}: [pr-cache-save] step {idx} (`{uses}`) has {shown}, so pull_request runs "
                        f"save `msys2-pkgs-*` package caches per PR ref (evicting default-branch caches); "
                        f"set `cache: false` or `cache: ${{{{ github.ref == 'refs/heads/{default_branch}' }}}}`"
                    )
            run_text = st.get("run")
            if isinstance(run_text, str) and run_defines_env_image_version(strip_shell_comments(run_text)):
                env_image_version_set = True
            if job_macos and isinstance(run_text, str):
                if run_exports_image_version(strip_shell_comments(run_text)):
                    errors.append(
                        f"{loc}: [macos-image-version] step {idx} exports `ImageVersion` via "
                        f"`$GITHUB_ENV`/`$GITHUB_OUTPUT` on a macOS job (cache keys built from it keep "
                        f"missing as hosted images rotate); hash `clang --version` + `xcrun --show-sdk-version`"
                    )
            if uses.startswith("actions/cache"):
                if isinstance(w, dict) and w.get("path") is not None:
                    wpath = str(w["path"])
                    for pline in wpath.splitlines():
                        p = pline.strip()
                        if p.startswith("!"):
                            errors.append(
                                f"{loc}: [cache-negation] step {idx} (`{uses}`) uses `!` negation "
                                f"(`{p}`) in `with.path`; list explicit paths or split "
                                f"`actions/cache/restore` + `actions/cache/save` instead"
                            )
                            break

            shell = str(st.get("shell") or "").strip().lower()
            run_body = st.get("run")
            if isinstance(run_body, str) and shell not in ("pwsh", "powershell", "cmd"):
                last_line = last_executable_shell_line(run_body)
                if END_TEST_WAIT_RE.match(last_line):
                    errors.append(
                        f"{loc}: [shell-wait] step {idx} ends with `{last_line}` which exits "
                        f"non-zero when the condition is false; use `if [ ... ]; then wait ...; fi`"
                    )

    # Rule [required-gate]: the aggregate `CI required` job a branch ruleset / merge queue
    # requires must judge every job of the workflow, whatever happened to them. A gate that
    # skips with a failed dependency, misses a job, only sees its own success, or (with a
    # `changes` path-decision job) does not look at that job's result and output would turn
    # "changes failed, everything skipped" or "a job not listed failed" into a green check.
    for job_id, job in jobs.items():
        if not isinstance(job, dict) or str(job.get("name") or "").strip() != "CI required":
            continue
        loc = f"{wf_name}:{job_id}"
        if not is_always_if(job.get("if")):
            errors.append(f"{loc}: [required-gate] `CI required` must run with `if: always()` (it judges failed and skipped jobs)")
        needs = as_str_list(job.get("needs"))
        missing = [j for j in jobs if j != job_id and j not in needs]
        if missing:
            errors.append(f"{loc}: [required-gate] `CI required` must need every other job; missing: {', '.join(missing)}")
        texts = [re.sub(r"\s+", "", t) for t in flatten_strings(job)]
        if not any("toJSON(needs)" in t for t in texts):
            errors.append(f"{loc}: [required-gate] `CI required` must hand `${{{{ toJSON(needs) }}}}` to its verdict (every job's result)")
        if "changes" in jobs:
            for ref in ("needs.changes.result", "needs.changes.outputs.code_changed"):
                if not any(ref in t for t in texts):
                    errors.append(
                        f"{loc}: [required-gate] with a `changes` job, `CI required` must check `{ref}` explicitly "
                        f"(a failed/cancelled `changes` or a missing output must be red, never all-skipped green)"
                    )

    # Rule [untrusted-checkout]: a workflow that runs with this repository's token and cache
    # scope whatever the pull request's origin (workflow_dispatch, pull_request_target,
    # workflow_run) must never check out or fetch pull-request code: a fork's code would run
    # with the base repository's permissions (release assets downstream CI executes, the default
    # branch's caches). Pull-request code runs under `pull_request` only (read-only token for
    # forks, cache scoped to the pull request).
    evs = set()
    if isinstance(on_node, str):
        evs = {on_node.strip()}
    elif isinstance(on_node, list):
        evs = {str(x).strip() for x in on_node if x is not None}
    elif isinstance(on_node, dict):
        evs = {str(k).strip() for k in on_node}
    risky = sorted(evs & {"workflow_dispatch", "pull_request_target", "workflow_run"})
    if risky:
        ref_bad = re.compile(r"refs/pull/|pull_request\.head|github\.head_ref|workflow_run\.head_|\binputs\.|github\.event\.inputs\.")
        run_bad = re.compile(r"refs/pull/|\bgh\s+pr\s+checkout\b|pull_request\.head|github\.head_ref|workflow_run\.head_")
        for job_id, job in jobs.items():
            if not isinstance(job, dict):
                continue
            loc = f"{wf_name}:{job_id}"
            if isinstance(job.get("uses"), str) and isinstance(job.get("with"), dict):
                for k, v in job["with"].items():
                    if isinstance(v, str) and ("ref" in str(k).lower()) and ref_bad.search(v):
                        errors.append(f"{loc}: [untrusted-checkout] {'/'.join(risky)} workflow passes a pull-request or input ref (`{k}: {v}`) to `{job['uses']}`; run pull-request code under `pull_request` only")
            for idx, st in enumerate(job.get("steps") or []):
                if not isinstance(st, dict):
                    continue
                uses = str(st.get("uses") or "")
                w = st.get("with") if isinstance(st.get("with"), dict) else {}
                if uses.startswith("actions/checkout") and isinstance(w.get("ref"), str) and ref_bad.search(w["ref"]):
                    errors.append(f"{loc}: [untrusted-checkout] step {idx} checks out `{w['ref']}` in a {'/'.join(risky)} workflow; run pull-request code under `pull_request` only")
                if uses.startswith("actions/checkout") and isinstance(w.get("repository"), str) and ref_bad.search(w["repository"]):
                    errors.append(f"{loc}: [untrusted-checkout] step {idx} checks out repository `{w['repository']}` in a {'/'.join(risky)} workflow")
                run_text = st.get("run")
                if isinstance(run_text, str) and run_bad.search(strip_shell_comments(run_text)):
                    errors.append(f"{loc}: [untrusted-checkout] step {idx} fetches pull-request code in a {'/'.join(risky)} workflow; run pull-request code under `pull_request` only")

    return errors


def check_repo(
    repo_root: str,
    allow_legacy_shards: dict,
    default_branch=None,
    allow_notarize_timeouts=None,
    max_timeout: int = 3,
    require_timing: bool = True,
    forbid_pr_cache_save: bool = False,
    write_job_pins=None,
):
    wf_dir = os.path.join(repo_root, ".github", "workflows")
    if not os.path.isdir(wf_dir):
        return [f"{wf_dir}: workflows directory not found"]
    wf_files = sorted(
        os.path.join(wf_dir, name)
        for name in os.listdir(wf_dir)
        if name.endswith(".yml") or name.endswith(".yaml")
    )
    if not wf_files:
        return [f"{wf_dir}: no .yml/.yaml workflow files found"]
    branch = default_branch or detect_default_branch(repo_root)
    all_errors = []
    cache_users = ([], [])
    for wf in wf_files:
        all_errors.extend(
            check_workflow_file(
                wf,
                allow_legacy_shards,
                branch,
                allow_notarize_timeouts,
                max_timeout=max_timeout,
                require_timing=require_timing,
                forbid_pr_cache_save=forbid_pr_cache_save,
                setup_pion_cache_users=cache_users,
                write_job_pins=write_job_pins,
            )
        )
    all_errors.extend(check_cache_parity(*cache_users))
    seen = {os.path.basename(wf) for wf in wf_files}
    for wf_name in sorted(set(write_job_pins or {}) - seen):
        all_errors.append(f"{wf_name}: [write-isolation] --isolate-write-jobs names a workflow that does not exist in {wf_dir}")
    return all_errors


# ---------------------------------------------------------------------------
# [path-dep-escape]: `pion.toml` path dependencies and workspace members stay inside the repository
# ---------------------------------------------------------------------------

try:
    import tomllib
except ImportError:  # Python < 3.11: the TOML 1.0 reader below
    tomllib = None

PATH_DEP_SKIP_DIRS = frozenset({"target", "out", "node_modules", "vendor", "build", "_build"})
DEP_TABLE_NAMES = ("dependencies", "dev-dependencies", "build-dependencies")
WINDOWS_ABS_RE = re.compile(r"^(?:[A-Za-z]:|[\\/]{2})")
GLOB_CHARS_RE = re.compile(r"[*?\[]")
GIT_LOCATION_ENV = ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE",
                    "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE")
SYMLINK_HOPS_MAX = 40


class TomlLiteError(Exception):
    pass


class TomlScalar:
    """A non-string TOML scalar (bool, number, date/time) kept as its source text."""

    __slots__ = ("raw",)

    def __init__(self, raw):
        self.raw = raw


TOML_BARE_KEY_RE = re.compile(r"[A-Za-z0-9_-]+")
TOML_SCALAR_RE = re.compile(
    r"(?:true|false|[+-]?(?:inf|nan)"
    r"|0x[0-9A-Fa-f](?:_?[0-9A-Fa-f])*|0o[0-7](?:_?[0-7])*|0b[01](?:_?[01])*"
    r"|\d{4}-\d{2}-\d{2}(?:[Tt ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:[Zz]|[+-]\d{2}:\d{2})?)?"
    r"|\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?"
    r"|[+-]?(?:0|[1-9](?:_?\d)*)(?:\.\d(?:_?\d)*)?(?:[eE][+-]?\d(?:_?\d)*)?)"
)
TOML_ESCAPES = {"b": "\b", "t": "\t", "n": "\n", "f": "\f", "r": "\r", "e": "\x1b", '"': '"', "\\": "\\"}


class TomlReader:
    """Character-level TOML reader (Python < 3.11 fallback for tomllib; zero dependencies).

    TOML 1.0 plus what TOML 1.1 (tomllib from Python 3.15) relaxes: multi-line inline tables with trailing
    commas, \\xHH and \\e escapes, times without seconds.

    Builds the same nested dict as tomllib for the keys, tables, arrays of tables, strings, arrays and inline
    tables a manifest can hold; other scalars become TomlScalar. Fails closed: anything left on a line after a
    header or key/value (other than a comment), a duplicate key, a redefined table or a bad escape is an error.
    """

    def __init__(self, text: str):
        self.s = text
        self.i = 0
        self.root = {}
        self.defined = set()  # ids of tables created by a header or filled by a dotted key / inline table
        self.frozen = set()  # ids of inline tables and static arrays: never extended
        self.headers = set()

    def err(self, msg):
        line = self.s.count("\n", 0, self.i) + 1
        raise TomlLiteError(f"line {line}: {msg}")

    def peek(self, k=0):
        j = self.i + k
        return self.s[j] if j < len(self.s) else ""

    def skip_ws(self):
        while self.peek() in (" ", "\t"):
            self.i += 1

    def skip_ws_nl_comments(self):
        while True:
            ch = self.peek()
            if ch in (" ", "\t", "\n"):
                self.i += 1
            elif ch == "\r" and self.peek(1) == "\n":
                self.i += 2
            elif ch == "#":
                self.comment()
            else:
                return

    def comment(self):
        while self.i < len(self.s) and self.s[self.i] not in "\r\n":
            ch = self.s[self.i]
            if (ord(ch) < 0x20 and ch != "\t") or ch == "\x7f":
                self.err("control character in comment")
            self.i += 1

    def end_of_line(self):
        self.skip_ws()
        if self.peek() == "#":
            self.comment()
        if self.peek() == "\r" and self.peek(1) == "\n":
            self.i += 2
        elif self.peek() == "\n":
            self.i += 1
        elif self.i < len(self.s):
            self.err(f"unexpected {self.s[self.i:self.i + 20]!r} after a value")

    def parse(self):
        while True:
            self.skip_ws_nl_comments()
            if self.i >= len(self.s):
                return self.root
            if self.peek() == "[":
                self.header()
            else:
                self.keyval(self.root)
            self.end_of_line()

    def key(self):
        parts = []
        while True:
            self.skip_ws()
            ch = self.peek()
            if ch == '"':
                parts.append(self.basic_string())
            elif ch == "'":
                parts.append(self.literal_string())
            else:
                m = TOML_BARE_KEY_RE.match(self.s, self.i)
                if not m:
                    self.err(f"bad key near {self.s[self.i:self.i + 20]!r}")
                parts.append(m.group(0))
                self.i = m.end()
            self.skip_ws()
            if self.peek() != ".":
                return parts
            self.i += 1

    def descend(self, table, parts, create_defined):
        for p in parts:
            nxt = table.get(p)
            if nxt is None:
                nxt = {}
                table[p] = nxt
                if create_defined:
                    self.defined.add(id(nxt))
            elif isinstance(nxt, list) and id(nxt) not in self.frozen and nxt and isinstance(nxt[-1], dict):
                nxt = nxt[-1]
            elif not isinstance(nxt, dict) or id(nxt) in self.frozen:
                self.err(f"key {p!r} is already defined as a value")
            table = nxt
        return table

    def header(self):
        array = self.peek(1) == "["
        self.i += 2 if array else 1
        parts = self.key()
        if self.s[self.i:self.i + (2 if array else 1)] != ("]]" if array else "]"):
            self.err("unterminated table header")
        self.i += 2 if array else 1
        parent = self.descend(self.root, parts[:-1], False)
        last = parts[-1]
        if array:
            arr = parent.get(last)
            if arr is None:
                arr = []
                parent[last] = arr
            elif not isinstance(arr, list) or id(arr) in self.frozen:
                self.err(f"[[{'.'.join(parts)}]] redefines a non-array")
            tbl = {}
            arr.append(tbl)
        else:
            tbl = parent.get(last)
            if tbl is None:
                tbl = {}
                parent[last] = tbl
            elif not isinstance(tbl, dict) or id(tbl) in self.frozen or id(tbl) in self.headers or id(tbl) in self.defined:
                self.err(f"table [{'.'.join(parts)}] is defined twice")
        self.headers.add(id(tbl))
        self.current = tbl

    def keyval(self, table):
        if table is self.root:
            table = getattr(self, "current", self.root)
        parts = self.key()
        if self.peek() != "=":
            self.err("expected '=' after a key")
        self.i += 1
        self.skip_ws()
        val = self.value()
        parent = self.descend(table, parts[:-1], True)
        if parts[-1] in parent:
            self.err(f"duplicate key {'.'.join(parts)!r}")
        parent[parts[-1]] = val

    def value(self):
        ch = self.peek()
        if ch == '"':
            return self.basic_string()
        if ch == "'":
            return self.literal_string()
        if ch == "[":
            return self.array()
        if ch == "{":
            return self.inline_table()
        m = TOML_SCALAR_RE.match(self.s, self.i)
        if not m or not m.group(0):
            self.err(f"bad value near {self.s[self.i:self.i + 20]!r}")
        self.i = m.end()
        return TomlScalar(m.group(0))

    def array(self):
        self.i += 1
        items = []
        while True:
            self.skip_ws_nl_comments()
            if self.peek() == "]":
                self.i += 1
                self.frozen.add(id(items))
                return items
            items.append(self.value())
            self.skip_ws_nl_comments()
            if self.peek() == ",":
                self.i += 1
            elif self.peek() != "]":
                self.err("expected ',' or ']' in an array")

    def inline_table(self):
        # TOML 1.1 (tomllib from Python 3.15): newlines, comments and a trailing comma are allowed inside.
        self.i += 1
        tbl = {}
        while True:
            self.skip_ws_nl_comments()
            if self.peek() == "}":
                self.i += 1
                self.freeze(tbl)
                return tbl
            parts = self.key()
            if self.peek() != "=":
                self.err("expected '=' in an inline table")
            self.i += 1
            self.skip_ws()
            val = self.value()
            parent = self.descend(tbl, parts[:-1], True)
            if parts[-1] in parent:
                self.err(f"duplicate key {'.'.join(parts)!r} in an inline table")
            parent[parts[-1]] = val
            self.skip_ws_nl_comments()
            if self.peek() == ",":
                self.i += 1
            elif self.peek() != "}":
                self.err("expected ',' or '}' in an inline table")

    def freeze(self, node):
        self.frozen.add(id(node))
        for v in node.values():
            if isinstance(v, dict):
                self.freeze(v)

    def literal_string(self):
        if self.s.startswith("'''", self.i):
            return self.multiline("'''", False)
        self.i += 1
        end = self.i
        while end < len(self.s) and self.s[end] != "'":
            if self.s[end] in "\r\n" or (ord(self.s[end]) < 0x20 and self.s[end] != "\t"):
                self.err("unterminated literal string")
            end += 1
        if end >= len(self.s):
            self.err("unterminated literal string")
        out = self.s[self.i:end]
        self.i = end + 1
        return out

    def basic_string(self):
        if self.s.startswith('"""', self.i):
            return self.multiline('"""', True)
        self.i += 1
        out = []
        while True:
            ch = self.peek()
            if ch == "" or ch in "\r\n":
                self.err("unterminated string")
            if ch == '"':
                self.i += 1
                return "".join(out)
            if ch == "\\":
                out.append(self.escape())
                continue
            if ord(ch) < 0x20 and ch != "\t" or ch == "\x7f":
                self.err("control character in string")
            out.append(ch)
            self.i += 1

    def escape(self):
        nxt = self.peek(1)
        if nxt in TOML_ESCAPES:
            self.i += 2
            return TOML_ESCAPES[nxt]
        if nxt in ("x", "u", "U"):  # \xHH is TOML 1.1
            width = {"x": 2, "u": 4, "U": 8}[nxt]
            hexs = self.s[self.i + 2:self.i + 2 + width]
            if len(hexs) != width or not all(c in "0123456789abcdefABCDEF" for c in hexs):
                self.err("bad unicode escape")
            cp = int(hexs, 16)
            if cp > 0x10FFFF or 0xD800 <= cp <= 0xDFFF:
                self.err("escape is not a unicode scalar value")
            self.i += 2 + width
            return chr(cp)
        self.err(f"bad escape \\{nxt}")

    def multiline(self, delim, basic):
        self.i += 3
        if self.s.startswith("\r\n", self.i):
            self.i += 2
        elif self.peek() == "\n":
            self.i += 1
        out = []
        while True:
            if self.i >= len(self.s):
                self.err("unterminated multi-line string")
            if self.s.startswith(delim, self.i):
                extra = 0
                while extra < 2 and self.peek(3 + extra) == delim[0]:
                    extra += 1
                out.append(delim[0] * extra)
                self.i += 3 + extra
                return "".join(out)
            ch = self.s[self.i]
            if basic and ch == "\\":
                j = self.i + 1
                while j < len(self.s) and self.s[j] in " \t":
                    j += 1
                if j < len(self.s) and self.s[j] in "\r\n":  # line-ending backslash: trim whitespace
                    while j < len(self.s) and self.s[j] in " \t\r\n":
                        j += 1
                    self.i = j
                    continue
                out.append(self.escape())
                continue
            if ch == "\r" and self.peek(1) == "\n":
                out.append("\n")
                self.i += 2
                continue
            if (ord(ch) < 0x20 and ch not in "\t\n") or ch == "\x7f":
                self.err("control character in string")
            out.append(ch)
            self.i += 1


def parse_toml(text: str, force_fallback: bool = False):
    if tomllib is not None and not force_fallback:
        try:
            return tomllib.loads(text)
        except tomllib.TOMLDecodeError as e:
            raise TomlLiteError(str(e))
    return TomlReader(text).parse()


def manifest_path_refs(doc):
    """Yield (what, raw_path) for every dependency `path` and `[workspace]` member path of a parsed pion.toml.

    Walks the parsed tree, so a `[dependencies.foo]` header, a dotted key and an inline table are the same:
    `dependencies` / `dev-dependencies` / `build-dependencies` at the top, under `workspace`, and under every
    `target.<cfg>`; `workspace.members` / `default-members` / `exclude`. A `path` that is not a string is
    yielded as-is (and rejected).
    """
    def dep_tables(owner):
        for name in DEP_TABLE_NAMES:
            tbl = owner.get(name) if isinstance(owner, dict) else None
            if isinstance(tbl, dict):
                yield name, tbl

    owners = [("", doc)]
    ws = doc.get("workspace")
    if isinstance(ws, dict):
        owners.append(("workspace.", ws))
        for key in ("members", "default-members", "exclude"):
            vals = ws.get(key)
            for item in vals if isinstance(vals, list) else ([] if vals is None else [vals]):
                yield f"[workspace].{key} entry", item
    targets = doc.get("target")
    if isinstance(targets, dict):
        for cfg, tbl in targets.items():
            owners.append((f"target.{cfg}.", tbl))
    for prefix, owner in owners:
        for table_name, tbl in dep_tables(owner):
            for dep, spec in tbl.items():
                if isinstance(spec, dict) and "path" in spec:
                    yield f"{prefix}{table_name} '{dep}'", spec["path"]


def is_within(root: str, path: str, pm=os.path) -> bool:
    try:
        return pm.commonpath([root, path]) == root
    except ValueError:  # different drives
        return False


def git_env():
    """The environment for git without variables that point it at another repository."""
    return {k: v for k, v in os.environ.items() if k not in GIT_LOCATION_ENV}


def git_toplevel(path: str):
    try:
        out = subprocess.run(
            ["git", "-C", path, "rev-parse", "--show-toplevel"],
            capture_output=True, text=True, timeout=10, check=False, env=git_env(),
        )
    except (OSError, subprocess.SubprocessError):
        return None
    top = out.stdout.strip()
    return top if out.returncode == 0 and top else None


def path_dep_boundary(repo_root: str) -> str:
    """The real repository root: the git top-level holding repo_root, else repo_root itself."""
    root_real = os.path.realpath(repo_root)
    top = git_toplevel(root_real)
    if top and is_within(os.path.realpath(top), root_real):
        return os.path.realpath(top)
    return root_real


class RepoTree:
    """What a path means inside the repository: the disk, plus the committed tree of HEAD.

    A sparse checkout leaves committed symlinks and directories off the disk; the committed symlink table
    (mode 120000 entries of `git ls-tree -r HEAD`) lets path resolution follow them anyway.
    """

    def __init__(self, bound: str, use_git: bool = True, pm=os.path):
        self.pm = pm  # the path module (ntpath in the self-test of Windows drive paths)
        self.bound = bound
        self.links = {}
        self.paths = set()
        if use_git:
            self._load_git()

    def _load_git(self):
        env = git_env()
        try:
            out = subprocess.run(
                ["git", "-C", self.bound, "ls-tree", "-r", "-z", "--full-tree", "HEAD"],
                capture_output=True, timeout=60, check=False, env=env,
            )
        except (OSError, subprocess.SubprocessError):
            return
        if out.returncode != 0:
            return
        link_oids = {}
        for rec in out.stdout.split(b"\0"):
            if not rec:
                continue
            meta, _, name = rec.partition(b"\t")
            fields = meta.split()
            rel = name.decode("utf-8", "surrogateescape")
            self.paths.add(rel)
            parts = rel.split("/")
            for k in range(1, len(parts)):
                self.paths.add("/".join(parts[:k]))
            if len(fields) == 3 and fields[0] == b"120000":
                link_oids[rel] = fields[2].decode()
        if not link_oids:
            return
        try:
            out = subprocess.run(
                ["git", "-C", self.bound, "cat-file", "--batch"],
                input="".join(f"{oid}\n" for oid in link_oids.values()).encode(),
                capture_output=True, timeout=60, check=False, env=env,
            )
        except (OSError, subprocess.SubprocessError):
            return
        data, pos = out.stdout, 0
        for rel, oid in link_oids.items():
            nl = data.find(b"\n", pos)
            if nl < 0:
                break
            hdr = data[pos:nl].split()
            if len(hdr) != 3 or hdr[1] != b"blob":
                pos = nl + 1
                continue
            size = int(hdr[2])
            self.links[rel] = data[nl + 1:nl + 1 + size].decode("utf-8", "surrogateescape")
            pos = nl + 1 + size + 1

    def rel(self, path: str):
        pm = self.pm
        if not is_within(self.bound, path, pm):
            return None
        r = pm.relpath(path, self.bound)
        return "" if r == "." else r.replace(pm.sep, "/")

    def link_target(self, path: str):
        if os.path.islink(path):
            return os.readlink(path)
        if not os.path.lexists(path):
            r = self.rel(path)
            if r is not None and r in self.links:
                return self.links[r]
        return None

    @staticmethod
    def split_parts(path: str):
        return [p for p in path.replace("\\", "/").split("/") if p]

    def resolve(self, path: str) -> str:
        """realpath over the disk and the committed symlinks (raises ValueError on a symlink loop).

        Drive-aware: `C:\\x` keeps its drive; a symlink target with a drive or a leading separator restarts
        from that root.
        """
        pm = self.pm
        drive, rest = pm.splitdrive(path)
        cur = drive + pm.sep
        pending = self.split_parts(rest)
        hops = 0
        while pending:
            comp = pending.pop(0)
            if comp == ".":
                continue
            if comp == "..":
                cur = pm.dirname(cur)
                continue
            nxt = pm.join(cur, comp)
            target = self.link_target(nxt)
            if target is None:
                cur = nxt
                continue
            hops += 1
            if hops > SYMLINK_HOPS_MAX:
                raise ValueError("too many levels of symbolic links")
            tdrive, trest = pm.splitdrive(target)
            if tdrive or target.startswith(("/", "\\")):
                drive = tdrive or drive
                cur = drive + pm.sep
            pending = self.split_parts(trest) + pending
        return cur

    def glob(self, pattern_abs: str):
        """Paths matching a workspace glob: on disk, in the committed tree, and through committed symlinks.

        The literal leading components are resolved first (so a committed symlink there is followed even
        when a sparse checkout left it off the disk); a committed symlink matching a leading part of the
        pattern is returned with the rest of the pattern appended, for the caller to resolve.
        """
        import fnmatch
        import glob as globmod
        pm = self.pm
        found = set(globmod.glob(pattern_abs))
        drive, rest = pm.splitdrive(pm.normpath(pattern_abs))
        comps = self.split_parts(rest)
        k = next((n for n, c in enumerate(comps) if GLOB_CHARS_RE.search(c)), len(comps))
        try:
            pre = self.resolve(pm.join(drive + pm.sep, *comps[:k]))
        except ValueError:
            return [pattern_abs]
        pre_rel = self.rel(pre)
        if pre_rel is None:
            return [pre]
        pat_parts = (pre_rel.split("/") if pre_rel else []) + comps[k:]

        def matches(parts):
            return all(fnmatch.fnmatchcase(c, p) for c, p in zip(parts, pat_parts))

        for cand in self.paths:
            parts = cand.split("/")
            if len(parts) == len(pat_parts) and matches(parts):
                found.add(pm.join(self.bound, *parts))
        for link in self.links:
            parts = link.split("/")
            if len(parts) <= len(pat_parts) and matches(parts):
                found.add(pm.join(self.bound, *parts, *pat_parts[len(parts):]))
        return sorted(found)


def walk_repo_files(repo_root: str, skip_dirs, want):
    """Sorted repository walk that never follows symlinks and skips hidden and build/vendor directories."""
    for dirpath, dirnames, filenames in os.walk(repo_root, followlinks=False):
        dirnames[:] = sorted(
            d for d in dirnames
            if not d.startswith(".") and d not in skip_dirs and not os.path.islink(os.path.join(dirpath, d))
        )
        for name in sorted(filenames):
            if want(name):
                yield os.path.join(dirpath, name)


def check_path_deps(repo_root: str, boundary=None, use_git: bool = True, force_fallback: bool = False) -> list:
    """[path-dep-escape]: every path a pion.toml depends on stays inside the repository root.

    Paths are resolved over the disk and the committed symlinks of HEAD; both the lexical path and the
    resolved one must be inside the real root, compared by path components (`/repo` never contains
    `/repo-evil`). Absolute paths fail; workspace globs are expanded on disk and in the committed tree; a
    symlinked pion.toml must point inside the repository.
    """
    root_real = os.path.realpath(repo_root)
    bound = boundary or path_dep_boundary(repo_root)
    tree = RepoTree(bound, use_git)
    hint = "depend on a published package version (pinned by pion.lock) or move the package into this repository"
    errors = []

    def inside(path):
        try:
            return is_within(bound, os.path.normpath(path)) and is_within(bound, tree.resolve(path))
        except ValueError:
            return False

    manifests = list(walk_repo_files(root_real, PATH_DEP_SKIP_DIRS, lambda n: n == "pion.toml"))
    on_disk = set(manifests)
    for rel, target in sorted(tree.links.items()):
        full = os.path.join(bound, *rel.split("/"))
        parts = rel.split("/")
        if (parts[-1] == "pion.toml" and full not in on_disk and is_within(root_real, full)
                and not any(p.startswith(".") or p in PATH_DEP_SKIP_DIRS for p in parts[:-1])):
            manifests.append(full)
    for manifest in manifests:
        loc = os.path.relpath(manifest, root_real).replace(os.sep, "/")
        if tree.link_target(manifest) is not None:
            if not inside(manifest):
                errors.append(f"{loc}: [path-dep-escape] pion.toml is a symlink that leaves the repository root")
                continue
        try:
            with open(manifest, encoding="utf-8") as f:
                refs = list(manifest_path_refs(parse_toml(f.read(), force_fallback)))
        except (OSError, UnicodeDecodeError, TomlLiteError, RecursionError) as e:
            errors.append(f"{loc}: [path-dep-escape] cannot read or parse manifest ({e}); fix it so its path dependencies can be checked")
            continue
        mdir = os.path.dirname(manifest)
        for what, raw in refs:
            if not isinstance(raw, str):
                errors.append(f"{loc}: [path-dep-escape] {what} path is not a string")
                continue
            if "\0" in raw:
                errors.append(f"{loc}: [path-dep-escape] {what} path {raw!r} contains a NUL character")
                continue
            if os.path.isabs(raw) or WINDOWS_ABS_RE.match(raw) or raw.startswith(("/", "\\")):
                errors.append(f"{loc}: [path-dep-escape] {what} uses absolute path '{raw}' (not portable, bypasses pion.lock); {hint}")
                continue
            joined = os.path.join(mdir, raw.replace("\\", "/"))
            bad = not inside(joined)
            if not bad and what.startswith("[workspace]") and GLOB_CHARS_RE.search(raw):
                pre_raw = GLOB_CHARS_RE.split(raw.replace("\\", "/"), 1)[0]
                prefix = pre_raw.rsplit("/", 1)[0] if "/" in pre_raw else ""
                bad = not inside(os.path.join(mdir, prefix)) or not all(inside(m) for m in tree.glob(joined))
            if bad:
                errors.append(f"{loc}: [path-dep-escape] {what} path '{raw}' resolves outside the repository root; {hint}")
    return errors


# ---------------------------------------------------------------------------
# [native-std-bypass]: application repositories must not hand-write native code that std/* already covers
# ---------------------------------------------------------------------------

NATIVE_EXTS = frozenset({".c", ".cc", ".cpp", ".cxx", ".h", ".hh", ".hpp", ".hxx", ".m", ".mm", ".swift"})
NATIVE_SKIP_DIRS = frozenset({
    "vendor", "third_party", "target", "out", "build", "node_modules", "Pods", "DerivedData",
})
NATIVE_RULES = (
    ("http-client", "std/fetch or std/http",
     ("WinHttpOpen", "WinHttpConnect", "NSURLSession", "curl_easy_init")),
    ("tls-stack", "std/tls",
     ("SSL_CTX_new", "SSL_new", "AcquireCredentialsHandle", "AcquireCredentialsHandleA", "AcquireCredentialsHandleW",
      "nw_protocol_tls_create_options", "SecTrustCreateWithCertificates")),
    ("local-ipc", "std/dial local_*",
     ("CreateNamedPipeA", "CreateNamedPipeW", "WaitNamedPipeA", "WaitNamedPipeW")),
    ("sqlite", "pion-native/sqlite", ("sqlite3_open", "sqlite3_open_v2", "sqlite3_open16")),
    ("keyring", "pion-native/keyring",
     ("SecItemAdd", "SecItemCopyMatching", "CryptProtectData", "CryptUnprotectData")),
    ("proc-spawn", "std/proc", ("CreateProcessA", "CreateProcessW", "posix_spawn", "posix_spawnp")),
)
NATIVE_RULE_IDS = tuple(r[0] for r in NATIVE_RULES)
NATIVE_RULE_REPLACEMENT = {r[0]: r[1] for r in NATIVE_RULES}
NATIVE_SYMBOL_RULE = {sym: r[0] for r in NATIVE_RULES for sym in r[2]}
NATIVE_SYMBOL_RE = re.compile(r"\b(" + "|".join(sorted(NATIVE_SYMBOL_RULE, key=len, reverse=True)) + r")\b")
NATIVE_RAW_STRING_RE = re.compile(r'R"([^()\\\s"]{0,16})\(')
NATIVE_C_SPECIAL_RE = re.compile(r"[/\"'R#]")
NATIVE_C_DIAG_RE = re.compile(r"#[ \t]*(?:error|warning)\b")
NATIVE_SWIFT_SPECIAL_RE = re.compile(r'[/"#()]')
NATIVE_SWIFT_STRING_RE = re.compile(r'(#*)("""|")')
NATIVE_ALLOW_LINE_RE = re.compile(r"^(.+):([a-z][a-z-]*)=([1-9]\d*)$")


def is_native_source(name: str) -> bool:
    return os.path.splitext(name)[1].lower() in NATIVE_EXTS


def blank_text(text: str) -> str:
    return "".join(c if c == "\n" else " " for c in text)


def c_line_end(src: str, i: int) -> int:
    """End of a logical C line from i: a newline ends it unless a backslash (then optional CR) precedes it."""
    n = len(src)
    while True:
        j = src.find("\n", i)
        if j < 0:
            return n
        k = j - 1
        if k >= 0 and src[k] == "\r":
            k -= 1
        if k >= 0 and src[k] == "\\":
            i = j + 1
            continue
        return j


def strip_c_source(src: str) -> str:
    """Blank C/C++/ObjC comments, string and char literals, and #error/#warning lines (keeping newlines).

    `//` comments continue over backslash-newline; '...' is a char literal unless it is a C++14 digit
    separator; C++ raw strings R"d(...)d" (also u8R/uR/UR/LR); `#error` / `#warning` directives with their
    continuation lines.
    """
    out = []
    i, n = 0, len(src)
    while i < n:
        ch = src[i]
        if src.startswith("//", i):
            j = c_line_end(src, i)
            out.append(blank_text(src[i:j]))
            i = j
            continue
        if src.startswith("/*", i):
            j = src.find("*/", i + 2)
            j = n if j < 0 else j + 2
            out.append(blank_text(src[i:j]))
            i = j
            continue
        if ch == "#":
            ls = src.rfind("\n", 0, i) + 1
            if not src[ls:i].strip() and NATIVE_C_DIAG_RE.match(src, i):
                j = c_line_end(src, i)
                out.append(blank_text(src[i:j]))
                i = j
                continue
        tok = ""
        if ch in "R'":
            k = i
            while k > 0 and (src[k - 1].isalnum() or src[k - 1] in "_'"):
                k -= 1
            tok = src[k:i]
        if src.startswith('R"', i) and tok in ("", "u8", "u", "U", "L"):
            m = NATIVE_RAW_STRING_RE.match(src, i)
            if m:
                end = src.find(")" + m.group(1) + '"', m.end())
                j = n if end < 0 else end + len(m.group(1)) + 2
                out.append(blank_text(src[i:j]))
                i = j
                continue
        if ch == "'" and not tok[:1].isdigit():  # not a C++14 digit separator
            j = i + 1
            while j < n and src[j] not in "'\n":
                j += 2 if src[j] == "\\" else 1
            j = min(n, j + 1)
            out.append(blank_text(src[i:j]))
            i = j
            continue
        if ch == '"':
            j = i + 1
            while j < n and src[j] not in '"\n':
                j += 2 if src[j] == "\\" else 1
            j = min(n, j + 1)
            out.append(blank_text(src[i:j]))
            i = j
            continue
        nxt = NATIVE_C_SPECIAL_RE.search(src, i + 1)
        j = nxt.start() if nxt else n
        out.append(src[i:j])
        i = j
    return "".join(out)


def strip_swift_code(src: str, i: int, out: list, interpolation: bool) -> int:
    """Lex Swift code from i, blanking comments and string text into out; returns the index it stopped at.

    Inside a string interpolation `\\(...)` (interpolation=True) it stops after the `)` that closes it, so
    the code of an interpolation, its own strings and comments included, is lexed by this same function.
    """
    n = len(src)
    depth = 0
    while i < n:
        ch = src[i]
        if src.startswith("//", i):
            j = src.find("\n", i)
            j = n if j < 0 else j
            out.append(blank_text(src[i:j]))
            i = j
            continue
        if src.startswith("/*", i):
            nest, j = 1, i + 2
            while j < n and nest:
                if src.startswith("/*", j):
                    nest, j = nest + 1, j + 2
                elif src.startswith("*/", j):
                    nest, j = nest - 1, j + 2
                else:
                    j += 1
            out.append(blank_text(src[i:j]))
            i = j
            continue
        if ch in "#\"":
            m = NATIVE_SWIFT_STRING_RE.match(src, i)
            if m and (ch == '"' or m.group(1)):
                i = strip_swift_string(src, m, out)
                continue
        if interpolation:
            if ch == "(":
                depth += 1
            elif ch == ")":
                if depth == 0:
                    out.append(" ")
                    return i + 1
                depth -= 1
        nxt = NATIVE_SWIFT_SPECIAL_RE.search(src, i + 1)
        j = nxt.start() if nxt else n
        out.append(src[i:j])
        i = j
    return i


def strip_swift_string(src: str, m, out: list) -> int:
    """Blank a Swift string literal starting at match m; interpolations are lexed as code."""
    n = len(src)
    hashes, quote = m.group(1), m.group(2)
    close = quote + hashes
    esc = "\\" + hashes
    out.append(blank_text(src[m.start():m.end()]))
    j = seg = m.end()
    while j < n:
        if src.startswith(close, j):
            out.append(blank_text(src[seg:j + len(close)]))
            return j + len(close)
        if src.startswith(esc + "(", j):
            out.append(blank_text(src[seg:j + len(esc) + 1]))
            j = seg = strip_swift_code(src, j + len(esc) + 1, out, True)
            continue
        if src.startswith(esc, j):
            j += len(esc) + 1
            continue
        if quote == '"' and src[j] == "\n":
            break
        j += 1
    out.append(blank_text(src[seg:j]))
    return j


def strip_native_source(src: str, swift: bool) -> str:
    """Blank comments and string/char literals (keeping newlines) so symbol names there are not counted.

    C family: see strip_c_source. Swift: `//`, nested `/* */`, "..." and \"\"\"...\"\"\" and raw #"..."#
    strings, whose `\\(...)` interpolations are lexed recursively as code.
    """
    if not swift:
        return strip_c_source(src)
    out = []
    strip_swift_code(src, 0, out, False)
    return "".join(out)


def walk_native_sources(root: str, errors: list):
    """Yield (path, rel_posix_path) of native sources; symlinks are followed only while they stay in the root.

    A symlinked source or directory that leaves the root is reported into errors; directory cycles stop.
    """
    stack = [(root, "", frozenset({os.path.realpath(root)}))]
    while stack:
        path, rel, seen = stack.pop()
        try:
            entries = sorted(os.listdir(path), reverse=True)
        except OSError:
            continue
        for name in entries:
            full = os.path.join(path, name)
            child_rel = f"{rel}/{name}" if rel else name
            is_link = os.path.islink(full)
            real = os.path.realpath(full) if is_link else None
            if os.path.isdir(full):
                if name.startswith(".") or name in NATIVE_SKIP_DIRS:
                    continue
                if is_link:
                    if not is_within(os.path.realpath(root), real):
                        errors.append(f"{child_rel}: [native-std-bypass] symlinked directory leaves the repository root; native sources must live in the repository")
                        continue
                    if real in seen:
                        continue
                real_dir = real or os.path.realpath(full)
                stack.append((full, child_rel, seen | {real_dir}))
            elif is_native_source(name):
                if is_link and not is_within(os.path.realpath(root), real):
                    errors.append(f"{child_rel}: [native-std-bypass] symlinked source leaves the repository root; native sources must live in the repository")
                    continue
                if os.path.isfile(full):
                    yield full, child_rel


def scan_native_glue(repo_root: str, errors=None):
    """{(rel_posix_path, rule): [(line, symbol), ...]} for application-side native code."""
    root = os.path.abspath(repo_root)
    hits = {}
    sink = [] if errors is None else errors
    for path, rel in walk_native_sources(root, sink):
        try:
            with open(path, encoding="utf-8", errors="replace") as f:
                code = strip_native_source(f.read(), path.lower().endswith(".swift"))
        except OSError:
            continue
        line, pos = 1, 0
        for m in NATIVE_SYMBOL_RE.finditer(code):
            line += code.count("\n", pos, m.start())
            pos = m.start()
            hits.setdefault((rel, NATIVE_SYMBOL_RULE[m.group(1)]), []).append((line, m.group(1)))
    return hits


def parse_native_allowlist(text: str, origin: str):
    """Parse `<rel_posix_path>:<rule>=<max_count>` lines; returns (dict, errors). Fails closed."""
    caps, errors = {}, []
    for ln, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        m = NATIVE_ALLOW_LINE_RE.match(line)
        if not m:
            errors.append(f"{origin}:{ln}: [native-std-bypass] invalid allowlist line {line!r} (expected <rel_posix_path>:<rule>=<max_count>)")
            continue
        rel, rule, cap = m.group(1), m.group(2), int(m.group(3))
        if rule not in NATIVE_RULE_IDS:
            errors.append(f"{origin}:{ln}: [native-std-bypass] unknown rule '{rule}' (known: {', '.join(NATIVE_RULE_IDS)})")
            continue
        if (rel != rel.strip() or rel.startswith("/") or "\\" in rel or "\0" in rel
                or any(p in ("", ".", "..") for p in rel.split("/"))):
            errors.append(f"{origin}:{ln}: [native-std-bypass] allowlist path '{rel}' must be a normalized repository-relative POSIX path")
            continue
        if (rel, rule) in caps:
            errors.append(f"{origin}:{ln}: [native-std-bypass] duplicate allowlist entry {rel}:{rule}")
            continue
        caps[(rel, rule)] = cap
    return caps, errors


def format_native_allowlist(hits) -> str:
    return "".join(f"{rel}:{rule}={len(v)}\n" for (rel, rule), v in sorted(hits.items()))


def check_native_glue(repo_root: str, caps) -> list:
    errors = []
    hits = scan_native_glue(repo_root, errors)
    for (rel, rule), found in sorted(hits.items()):
        actual = len(found)
        cap = caps.get((rel, rule))
        syms = ", ".join(f"{s}@{ln}" for ln, s in found)
        use = NATIVE_RULE_REPLACEMENT[rule]
        if cap is None:
            errors.append(
                f"{rel}: [native-std-bypass] {rule}: {actual} native call(s) ({syms}) duplicate a Pion primitive; "
                f"use {use} instead"
            )
        elif actual > cap:
            errors.append(
                f"{rel}: [native-std-bypass] {rule}: {actual} native call(s) ({syms}) exceed the allowlist cap {cap}; "
                f"the allowlist only shrinks: use {use} for new code"
            )
    for (rel, rule), cap in sorted(caps.items()):
        actual = len(hits.get((rel, rule), ()))
        if actual < cap:
            fix = f"lower it to {rel}:{rule}={actual}" if actual else "delete that line"
            errors.append(
                f"{rel}: [native-std-bypass-ratchet] {rule}: allowlist cap {cap} but only {actual} remain; {fix}"
            )
    return errors


def toml_shape(node):
    """A parsed TOML tree with non-string scalars erased, to compare TomlReader with tomllib."""
    if isinstance(node, dict):
        return {k: toml_shape(v) for k, v in node.items()}
    if isinstance(node, list):
        return [toml_shape(v) for v in node]
    return node if isinstance(node, str) else "<scalar>"


def run_redline_self_test(tmp: str):
    """[path-dep-escape] and [native-std-bypass] cases; returns (case_count, failure_message_or_None)."""
    count = 0

    def write(path, body):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            f.write(body)

    def quiet_main(argv):
        devnull = open(os.devnull, "w")
        saved_out, saved_err = sys.stdout, sys.stderr
        buf = []

        class Tee:
            def write(self, s):
                buf.append(s)

            def flush(self):
                pass

        sys.stdout, sys.stderr = Tee(), devnull
        try:
            rc = main(argv)
        finally:
            sys.stdout, sys.stderr = saved_out, saved_err
            devnull.close()
        return rc, "".join(buf)

    wf = (
        "name: ci\non:\n  workflow_dispatch:\njobs:\n  a:\n    runs-on: ubuntu-latest\n    timeout-minutes: 3\n"
        "    steps:\n      - run: echo \"JOB_START_EPOCH=$(date +%s)\" >> \"$GITHUB_ENV\"\n      - run: echo ok\n"
        "      - if: always()\n        run: echo \"::warning title=CI duration > 60s::a\"\n"
    )

    # --- R3 [path-dep-escape] ---
    pkg = '[package]\nname = "x"\nversion = "0.1.0"\n'
    dep_cases = [
        # (name, {rel_path: body}, want_error_count)
        ("sibling-ok", {"packages/app/pion.toml": pkg + '[dependencies]\ncore = { path = "../core" }\njson = { path = "../../std/json" }\n'}, 0),
        ("escape", {"app/pion.toml": pkg + '[dependencies]\ninvar = { path = "../../invar" }\n'}, 1),
        ("prefix-confusion", {"pion.toml": pkg + '[dependencies]\nevil = { path = "../repo-evil/lib" }\n'}, 1),
        ("absolute", {"pion.toml": pkg + '[dependencies]\na = { path = "/opt/lib" }\nb = { path = "C:\\\\libs\\\\b" }\n'}, 2),
        ("workspace-member", {"pion.toml": '[workspace]\nmembers = [\n  "packages/a",\n  "../outside", # trailing comment\n]\ndefault-members = ["packages/a"]\nexclude = ["../x"]\n'}, 2),
        ("dep-subtable", {"pion.toml": pkg + '[dependencies.foo]\nversion = "1"\npath = "../outside"\n'}, 1),
        ("dotted-key", {"pion.toml": pkg + '[dependencies]\nfoo.path = "../outside"\n'}, 1),
        ("dev-and-target", {"pion.toml": pkg + "[dev-dependencies]\nt = { path = '../t' }\n[target.'cfg(unix)'.dependencies]\nu = { path = \"../u\" }\n[workspace.dependencies]\nw = { path = \"../w\" }\n"}, 3),
        ("multiline-inline", {"a/pion.toml": pkg + '[dependencies]\nfoo = { package = "foo",\n  path = "../../outside" }\n'}, 1),
        ("comment-and-other-tables", {"pion.toml": pkg + '# path = "../outside"\n[link]\nc_sources = ["../outside/x.c"]\n[dependencies]\n# foo = { path = "../outside" }\nfoo = "1.0" # path = "../outside"\nbar = { version = "1", features = ["path = ../x"] }\n'}, 0),
        ("skipped-dirs", {"target/pion.toml": pkg + '[dependencies]\nx = { path = "../../../x" }\n', ".hidden/pion.toml": pkg + '[dependencies]\nx = { path = "../../../x" }\n', "node_modules/m/pion.toml": pkg + '[dependencies]\nx = { path = "../../../../x" }\n'}, 0),
        ("multiline-string", {"pion.toml": '[package]\nname = "x"\ndescription = """\nIt\'s [not] a = table\n# path = "../no"\n"""\nnotes = \'\'\'\n{ path = "../no" }\n\'\'\'\n[dependencies]\nok = { path = "sub", optional = true }\nbad = { path = "../outside" }\n'}, 1),
        ("unparsable", {"pion.toml": pkg + '[dependencies]\nfoo = { path = "../x"\n'}, 1),
        # Round-1 adversarial TOML: the reader must not lose sync on quotes, escapes or comments.
        ("triple-quote-in-string", {"pion.toml": pkg + 'note = "\'\'\'"\n[dependencies]\nbad = { path = "../outside" }\n'}, 1),
        ("multiline-path", {"pion.toml": pkg + '[dependencies]\nbad = { path = """\n../outside""" }\n'}, 1),
        ("unicode-escape-path", {"pion.toml": pkg + '[dependencies]\nbad = { path = "\\u002e\\u002e/outside" }\nbad2 = { path = "\\U0000002e\\U0000002e/o" }\n'}, 2),
        ("line-ending-backslash", {"pion.toml": pkg + '[dependencies]\nbad = { path = """..\\\n    /outside""" }\n'}, 1),
        ("hash-in-string", {"pion.toml": '[package]\nname = "x"\ndescription = "color #fff [x] \\" # y"\n[dependencies]\nok = { path = "sub" } # path = "../no"\n'}, 0),
        ("workspace-dotted-and-inline", {"a/pion.toml": 'workspace.members = ["../../x"]\n', "b/pion.toml": 'workspace = { members = ["ok", "../../y"], exclude = ["../../z"] }\n'}, 3),
        ("target-subtable", {"pion.toml": pkg + "[target.'cfg(unix)'.dependencies.foo]\npath = \"../x\"\n[target.win.dev-dependencies]\nbar.path = \"../y\"\n"}, 2),
        ("root-dotted-deps", {"pion.toml": 'dependencies.foo.path = "../x"\ndev-dependencies = { bar = { path = "../y" } }\n[package]\nname = "x"\n'}, 2),
        ("nul-and-non-string", {"pion.toml": pkg + '[dependencies]\na = { path = "ok\\u0000/../../x" }\nb = { path = 5 }\n'}, 2, "NUL"),
        ("array-of-tables", {"pion.toml": pkg + '[[bin]]\nname = "a"\n[[bin]]\nname = "b"\n[dependencies]\nok = { path = "sub" }\n'}, 0),
        ("trailing-garbage", {"pion.toml": pkg + '[dependencies]\nfoo = "a" "b"\n'}, 1, "cannot read or parse"),
        ("header-trailing", {"pion.toml": pkg + '[dependencies] foo = { path = "sub" }\n'}, 1, "cannot read or parse"),
        ("duplicate-key", {"pion.toml": pkg + '[dependencies]\nfoo = { path = "../x" }\nfoo = "1"\n'}, 1),
        ("table-twice", {"pion.toml": pkg + '[dependencies]\n[dependencies]\nfoo = { path = "../x" }\n'}, 1),
    ]
    toml11_trees = {  # fixtures whose syntax only TOML 1.1 allows (multi-line inline table)
        "multiline-inline": {"package": {"name": "x", "version": "0.1.0"},
                             "dependencies": {"foo": {"package": "foo", "path": "../../outside"}}},
    }
    for name, files, want, *must in dep_cases:
        repo = os.path.join(tmp, "deps", name, "repo")
        for rel, body in files.items():
            write(os.path.join(repo, rel), body)
        for fallback in (False, True):
            errs = check_path_deps(repo, boundary=os.path.realpath(repo), use_git=False, force_fallback=fallback)
            if (len(errs) != want or not all("[path-dep-escape]" in e for e in errs)
                    or (must and not any(must[0] in e for e in errs))):
                return count, f"path-dep case {name} ({'fallback' if fallback else 'default'} TOML reader): want {want} errors, got {errs}"
            count += 1
        # The fallback reader and tomllib agree on every fixture (same tree, or both reject it).
        if tomllib is not None:
            for body in files.values():
                try:
                    want_doc = toml_shape(tomllib.loads(body))
                except tomllib.TOMLDecodeError:
                    want_doc = "error"
                try:
                    got_doc = toml_shape(TomlReader(body).parse())
                except TomlLiteError:
                    got_doc = "error"
                if want_doc == "error" and name in toml11_trees:
                    # TOML 1.1 syntax: tomllib before Python 3.15 implements TOML 1.0 and rejects it; the
                    # reader accepts it (as tomllib 3.15+ does) and must still find the escaping path.
                    want_doc = toml11_trees[name]
                if want_doc != got_doc:
                    return count, f"TOML reader differs from tomllib on {name}: {got_doc} vs {want_doc}"
                count += 1
    # A symlink inside the repository pointing outside it: lexically inside, really outside.
    sym_repo = os.path.join(tmp, "deps", "symlink", "repo")
    write(os.path.join(tmp, "deps", "symlink", "outside", "lib", "pion.toml"), pkg)
    write(os.path.join(sym_repo, "app", "pion.toml"), pkg + '[dependencies]\nlib = { path = "../link/lib" }\n')
    try:
        os.symlink(os.path.join(tmp, "deps", "symlink", "outside"), os.path.join(sym_repo, "link"))
    except OSError:
        pass
    else:
        errs = check_path_deps(sym_repo, boundary=os.path.realpath(sym_repo))
        if len(errs) != 1 or "outside the repository root" not in errs[0]:
            return count, f"path-dep symlink escape: want 1 error, got {errs}"
        count += 1
    # Symlinked pion.toml: outside fails, inside is read through the link.
    lnk_repo = os.path.join(tmp, "deps", "manifest-link", "repo")
    write(os.path.join(tmp, "deps", "manifest-link", "outside", "pion.toml"), pkg)
    write(os.path.join(lnk_repo, "real", "pion.toml"), pkg + '[dependencies]\nbad = { path = "../../outside" }\n')
    os.makedirs(os.path.join(lnk_repo, "a"), exist_ok=True)
    os.makedirs(os.path.join(lnk_repo, "b"), exist_ok=True)
    os.symlink(os.path.join("..", "..", "outside", "pion.toml"), os.path.join(lnk_repo, "a", "pion.toml"))
    os.symlink(os.path.join("..", "real", "pion.toml"), os.path.join(lnk_repo, "b", "pion.toml"))
    errs = check_path_deps(lnk_repo, boundary=os.path.realpath(lnk_repo))
    if sorted(e.split(":")[0] for e in errs) != ["a/pion.toml", "b/pion.toml", "real/pion.toml"] \
            or "symlink that leaves" not in errs[0]:
        return count, f"path-dep symlinked manifests: got {errs}"
    count += 1
    # Workspace globs expand on disk: packages/* must not reach a symlink that leaves the repository.
    glob_repo = os.path.join(tmp, "deps", "glob", "repo")
    write(os.path.join(tmp, "deps", "glob", "outside", "pion.toml"), pkg)
    write(os.path.join(glob_repo, "pion.toml"), '[workspace]\nmembers = ["packages/*"]\n')
    write(os.path.join(glob_repo, "packages", "ok", "pion.toml"), pkg)
    if check_path_deps(glob_repo, boundary=os.path.realpath(glob_repo)):
        return count, "path-dep: an in-repository workspace glob must pass"
    count += 1
    os.symlink(os.path.join("..", "..", "outside"), os.path.join(glob_repo, "packages", "evil"))
    errs = check_path_deps(glob_repo, boundary=os.path.realpath(glob_repo))
    if len(errs) != 1 or "packages/*" not in errs[0]:
        return count, f"path-dep: a workspace glob reaching a symlink outside must fail, got {errs}"
    count += 1
    # A literal prefix of a glob is whole components only: `lib?` does not reach the symlink `lib`.
    write(os.path.join(glob_repo, "pion.toml"), '[workspace]\nmembers = ["lib?", "packages/o*"]\n')
    os.symlink(os.path.join("..", "outside"), os.path.join(glob_repo, "lib"))
    errs = check_path_deps(glob_repo, boundary=os.path.realpath(glob_repo))
    if errs:
        return count, f"path-dep: a glob prefix must be whole components, got {errs}"
    count += 1
    # Windows drive paths resolve with their drive (ntpath, on every host), including symlink targets with
    # a drive or a leading separator; a symlink loop is an error.
    import ntpath
    wt = RepoTree("C:\\repo", use_git=False, pm=ntpath)
    wt.links = {"link": "..\\outside", "abs": "D:\\x", "rooted": "\\other", "sub/l2": "../core", "loop": "loop2", "loop2": "loop"}
    for path, want_res, want_rel in (
        ("C:\\repo\\app\\..\\core", "C:\\repo\\core", "core"),
        ("C:\\repo\\link\\lib", "C:\\outside\\lib", None),
        ("C:\\repo\\abs\\y", "D:\\x\\y", None),
        ("C:\\repo\\rooted\\z", "C:\\other\\z", None),
        ("C:\\repo\\sub\\l2\\m", "C:\\repo\\core\\m", "core/m"),
        ("C:\\repo\\a/b\\..\\c", "C:\\repo\\a\\c", "a/c"),
    ):
        got = wt.resolve(path)
        if got != want_res or wt.rel(got) != want_rel:
            return count, f"RepoTree.resolve({path!r}) with ntpath: got {got!r} (rel {wt.rel(got)!r}), want {want_res!r} ({want_rel!r})"
        count += 1
    try:
        wt.resolve("C:\\repo\\loop\\x")
    except ValueError:
        count += 1
    else:
        return count, "RepoTree.resolve must reject a symlink loop"
    # Sparse checkouts: committed symlinks that are not on disk are still followed (from the HEAD tree),
    # with GIT_DIR / GIT_WORK_TREE of another repository in the environment ignored.
    git_ok = git_toplevel(tmp) is None and bool(__import__("shutil").which("git"))
    if git_ok:
        sp_root = os.path.join(tmp, "deps", "sparse")
        sp_repo = os.path.join(sp_root, "repo")
        write(os.path.join(sp_root, "outside", "lib", "pion.toml"), pkg)
        write(os.path.join(sp_repo, "app", "pion.toml"), pkg + '[dependencies]\nlib = { path = "../link/lib" }\n')
        write(os.path.join(sp_repo, "ws", "pion.toml"), '[workspace]\nmembers = ["../packages/*"]\n')
        write(os.path.join(sp_repo, "packages", "ok", "pion.toml"), pkg)
        os.symlink(os.path.join("..", "outside"), os.path.join(sp_repo, "link"))
        os.symlink(os.path.join("..", "..", "outside"), os.path.join(sp_repo, "packages", "evil"))
        # Globs through committed symlinks: a literal prefix that is a link, and a link matching a wildcard.
        os.symlink("packages", os.path.join(sp_repo, "link_in_repo"))
        os.symlink(os.path.join("..", "outside"), os.path.join(sp_repo, "ab"))
        write(os.path.join(sp_root, "outside", "sub", "pion.toml"), pkg)
        write(os.path.join(sp_repo, "ws2", "pion.toml"), '[workspace]\nmembers = ["../link_in_repo/*"]\n')
        write(os.path.join(sp_repo, "ws3", "pion.toml"), '[workspace]\nmembers = ["../a*/sub"]\n')
        write(os.path.join(sp_repo, "ws4", "pion.toml"), '[workspace]\nmembers = ["../a*/b/c"]\n')
        write(os.path.join(sp_repo, "ws5", "pion.toml"), '[workspace]\nmembers = ["../packages/o?"]\n')
        genv = dict(git_env(), GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@example.com",
                    GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@example.com")
        for cmd in (["init", "-q"], ["add", "-A"], ["commit", "-q", "-m", "fixture"]):
            subprocess.run(["git", "-C", sp_repo] + cmd, capture_output=True, check=False, env=genv)
        os.unlink(os.path.join(sp_repo, "link"))
        os.unlink(os.path.join(sp_repo, "packages", "evil"))
        os.unlink(os.path.join(sp_repo, "link_in_repo"))
        os.unlink(os.path.join(sp_repo, "ab"))
        saved_env = {k: os.environ.get(k) for k in ("GIT_DIR", "GIT_WORK_TREE")}
        os.environ["GIT_DIR"] = os.path.join(tmp, "no-such-git-dir")
        os.environ["GIT_WORK_TREE"] = tmp
        try:
            errs = check_path_deps(sp_repo)
            blind = check_path_deps(sp_repo, use_git=False)
        finally:
            for k, v in saved_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
        want_sparse = ["app/pion.toml", "ws/pion.toml", "ws2/pion.toml", "ws3/pion.toml", "ws4/pion.toml"]
        if sorted(e.split(":")[0] for e in errs) != want_sparse or blind:
            return count, f"path-dep sparse checkout: want app + ws errors from the HEAD tree (and none without it), got {errs} / {blind}"
        count += 1
    # CLI: on by default (repository root is the git top-level, which a nested check sees too),
    # --no-check-path-deps turns it off.
    cli_repo = os.path.join(tmp, "deps", "cli")
    write(os.path.join(cli_repo, ".github", "workflows", "ci.yml"), wf)
    write(os.path.join(cli_repo, "app", "pion.toml"), pkg + '[dependencies]\nx = { path = "../../elsewhere" }\n')
    write(os.path.join(cli_repo, "pkgs", "a", "pion.toml"), pkg + '[dependencies]\nb = { path = "../../app" }\n')
    subprocess.run(["git", "init", "-q", cli_repo], capture_output=True, check=False)
    for argv, want in (
        (["--default-branch", "main", cli_repo], 1),
        (["--default-branch", "main", "--no-check-path-deps", cli_repo], 0),
    ):
        rc, _ = quiet_main(argv)
        if rc != want:
            return count, f"path-dep main({argv}) returned {rc}, want {want}"
        count += 1
    if git_toplevel(cli_repo):
        nested = check_path_deps(os.path.join(cli_repo, "pkgs"))
        if nested:
            return count, f"path-dep: a dependency inside the git top-level must pass from a nested repo_root, got {nested}"
        count += 1

    # --- R2 [native-std-bypass] ---
    nrepo = os.path.join(tmp, "native")
    write(os.path.join(nrepo, ".github", "workflows", "ci.yml"), wf)
    write(os.path.join(nrepo, "src", "net.c"), (
        '#include <curl/curl.h>\n'
        '// curl_easy_init() in a comment\n'
        '/* WinHttpOpen\n   SSL_new */\n'
        'static const char *m = "curl_easy_init failed: \\"SSL_CTX_new\\"";\n'
        "static char q = '\"'; int big = 1'000; void *h = curl_easy_init();\n"
        'void f(void) { CURL *c = curl_easy_init(); SSL_CTX *x = SSL_CTX_new(m); SSL *s = SSL_new(x); }\n'
        'const char *r = R"x(sqlite3_open(")x";\n'
    ))
    write(os.path.join(nrepo, "src", "win.cpp"), (
        "HANDLE p = CreateNamedPipeW(L\"\\\\\\\\.\\\\pipe\\\\x\", 0, 0, 0, 0, 0, 0, 0);\n"
        "CreateProcessW(0, 0, 0, 0, 0, 0, 0, 0, 0, 0); AcquireCredentialsHandleW(0); AcquireCredentialsHandle(0);\n"
        "CryptProtectData(0); int AcquireCredentialsHandleX = 0;\n"
    ))
    write(os.path.join(nrepo, "mac", "Store.swift"), (
        '/* outer /* nested SecItemAdd */ still comment sqlite3_open */\n'
        'let s = "posix_spawn \\(SecItemCopyMatching(q))"\n'
        'let r = #"NSURLSession "quoted" posix_spawnp"#\n'
        'let t = """\n  sqlite3_open_v2\n  """\n'
        'let u = URLSession.shared; sqlite3_open_v2(p, &db, 0, nil); posix_spawnp(&pid, "x", nil, nil, nil, nil)\n'
    ))
    write(os.path.join(nrepo, "mac", "Bridge.m"), 'NSURLSession *s = [NSURLSession sharedSession]; nw_protocol_tls_create_options();\n')
    write(os.path.join(nrepo, "vendor", "curl.c"), "curl_easy_init();\n")
    write(os.path.join(nrepo, "third_party", "x.c"), "SSL_new();\n")
    write(os.path.join(nrepo, "Pods", "y.m"), "SecItemAdd();\n")
    write(os.path.join(nrepo, "src", "notes.txt"), "curl_easy_init();\n")
    want_hits = {
        ("mac/Bridge.m", "http-client"): 2,
        ("mac/Bridge.m", "tls-stack"): 1,
        ("mac/Store.swift", "keyring"): 1,
        ("mac/Store.swift", "proc-spawn"): 1,
        ("mac/Store.swift", "sqlite"): 1,
        ("src/net.c", "http-client"): 2,
        ("src/net.c", "tls-stack"): 2,
        ("src/win.cpp", "keyring"): 1,
        ("src/win.cpp", "local-ipc"): 1,
        ("src/win.cpp", "proc-spawn"): 1,
        ("src/win.cpp", "tls-stack"): 2,
    }
    got_hits = {k: len(v) for k, v in scan_native_glue(nrepo).items()}
    if got_hits != want_hits:
        return count, f"native scan: want {want_hits}, got {got_hits}"
    count += 1
    if {r for _, r in want_hits} != set(NATIVE_RULE_IDS):
        return count, "native scan fixture must cover all six rules"
    no_allow = check_native_glue(nrepo, {})
    if len(no_allow) != len(want_hits) or not all("[native-std-bypass]" in e and " use " in e for e in no_allow):
        return count, f"native: every unlisted hit must fail with its replacement, got {no_allow}"
    count += 1
    baseline = format_native_allowlist(scan_native_glue(nrepo))
    caps, perr = parse_native_allowlist(baseline, "baseline")
    if perr or check_native_glue(nrepo, caps):
        return count, f"native: --print-native-allowlist output must round-trip clean, got {perr} / {check_native_glue(nrepo, caps)}"
    count += 1
    over = dict(caps)
    over[("src/net.c", "tls-stack")] = 1
    errs = check_native_glue(nrepo, over)
    if len(errs) != 1 or "exceed the allowlist cap 1" not in errs[0]:
        return count, f"native: a count above its cap must fail, got {errs}"
    count += 1
    loose = dict(caps)
    loose[("src/net.c", "tls-stack")] = 3
    loose[("src/gone.c", "sqlite")] = 2
    errs = check_native_glue(nrepo, loose)
    if len(errs) != 2 or not all("[native-std-bypass-ratchet]" in e for e in errs) \
            or "src/net.c:tls-stack=2" not in errs[1] or "delete that line" not in errs[0]:
        return count, f"native: a cap above the actual count (or a deleted file) must fail the ratchet, got {errs}"
    count += 1
    for bad, sub in (
        ("src/net.c:tls-stack=2\nsrc/net.c:tls-stack=2\n", "duplicate"),
        ("src/net.c:tls-stack\n", "invalid allowlist line"),
        ("src/net.c:tls-stack=0\n", "invalid allowlist line"),
        ("src/net.c:no-such-rule=1\n", "unknown rule"),
        ("../net.c:tls-stack=1\n", "normalized repository-relative"),
        ("/abs/net.c:tls-stack=1\n", "normalized repository-relative"),
    ):
        _, perr = parse_native_allowlist("# comment\n\n" + bad, "allow.txt")
        if len(perr) != 1 or sub not in perr[0]:
            return count, f"native allowlist {bad!r}: want one error containing {sub!r}, got {perr}"
        count += 1
    # CLI: opt-in, allowlist file, fail closed on a broken allowlist, --print-native-allowlist round trip.
    allow = os.path.join(tmp, "native-allow.txt")
    rc, printed = quiet_main(["--print-native-allowlist", nrepo])
    if rc != 0 or printed != baseline:
        return count, f"native: --print-native-allowlist printed {printed!r} (rc {rc}), want {baseline!r}"
    count += 1
    write(allow, "# existing debt\n" + printed)
    bad_allow = os.path.join(tmp, "native-allow-bad.txt")
    write(bad_allow, printed + printed.splitlines()[0] + "\n")
    empty = os.path.join(tmp, "native-empty")
    write(os.path.join(empty, ".github", "workflows", "ci.yml"), wf)
    write(os.path.join(empty, "a.c"), "int main(void) { return 0; }\n")
    for argv, want in (
        (["--default-branch", "main", nrepo], 0),
        (["--default-branch", "main", "--check-native-glue", nrepo], 1),
        (["--default-branch", "main", "--check-native-glue", "--native-allowlist", allow, nrepo], 0),
        (["--default-branch", "main", "--native-allowlist", allow, nrepo], 0),
        (["--default-branch", "main", "--check-native-glue", "--native-allowlist", bad_allow, nrepo], 1),
        (["--default-branch", "main", "--check-native-glue", "--native-allowlist", os.path.join(tmp, "nope.txt"), nrepo], 1),
        (["--default-branch", "main", "--check-native-glue", "--native-allowlist", allow, empty], 1),
        (["--default-branch", "main", "--check-native-glue", empty], 0),
        (["--default-branch", "main", "--native-allowlist"], 2),
    ):
        rc, _ = quiet_main(argv)
        if rc != want:
            return count, f"native main({argv}) returned {rc}, want {want}"
        count += 1
    rc, printed = quiet_main(["--print-native-allowlist", empty])
    if rc != 0 or printed != "":
        return count, f"native: --print-native-allowlist with no hits must print nothing, got {printed!r}"
    count += 1
    # Round-1 adversarial native cases.
    arepo = os.path.join(tmp, "native-adv")
    write(os.path.join(arepo, "src", "Net.C"), "void f(void) { curl_easy_init(); }\n")
    write(os.path.join(arepo, "src", "x.hxx"), "SSL_new();\n")
    write(os.path.join(arepo, "mac", "Store.SWIFT"), (
        'let a = "\\(f("))"))"; let s = NSURLSession.shared\n'
        'let b = "\\(f("NSURLSession"))" + "\\(g(/* ) SecItemAdd */ 1))"\n'
        'let c = #"\\#(h("posix_spawn"))"# ; let d = "\\(k((1)))"; sqlite3_open(p)\n'
    ))
    write(os.path.join(arepo, "src", "cont.c"), (
        "// note \\\n curl_easy_init() continues the comment\n"
        "// crlf \\\r\n SSL_new() too\r\n"
        "#error don't call 'curl_easy_init' here\n"
        "  #  warning use std/tls, \\\n not SSL_CTX_new\n"
        "#define X 1 /* */\n"
        "int y = CreateProcessW(0);\n"
    ))
    write(os.path.join(arepo, "mac", "My App", "Bridge.m"), "[NSURLSession sharedSession];\n")
    write(os.path.join(arepo, "shared", "real.c"), "posix_spawnp(0);\n")
    write(os.path.join(tmp, "native-adv-outside", "evil.c"), "curl_easy_init();\n")
    os.symlink(os.path.join("..", "shared", "real.c"), os.path.join(arepo, "src", "alias.c"))
    os.symlink(os.path.join("..", "shared"), os.path.join(arepo, "src", "shared_dir"))
    os.symlink("..", os.path.join(arepo, "shared", "loop"))
    want_adv = {
        ("mac/My App/Bridge.m", "http-client"): [1],
        ("mac/Store.SWIFT", "http-client"): [1],
        ("mac/Store.SWIFT", "sqlite"): [3],
        ("shared/real.c", "proc-spawn"): [1],
        ("src/Net.C", "http-client"): [1],
        ("src/alias.c", "proc-spawn"): [1],
        ("src/cont.c", "proc-spawn"): [9],
        ("src/shared_dir/real.c", "proc-spawn"): [1],
        ("src/x.hxx", "tls-stack"): [1],
    }
    walk_errs = []
    got_adv = {k: [ln for ln, _ in v] for k, v in scan_native_glue(arepo, walk_errs).items()}
    if got_adv != want_adv or walk_errs:
        return count, f"native adversarial scan: want {want_adv}, got {got_adv} / {walk_errs}"
    count += 1
    os.symlink(os.path.join(tmp, "native-adv-outside", "evil.c"), os.path.join(arepo, "src", "evil.c"))
    os.symlink(os.path.join(tmp, "native-adv-outside"), os.path.join(arepo, "ext"))
    walk_errs = []
    scan_native_glue(arepo, walk_errs)
    if sorted(e.split(":")[0] for e in walk_errs) != ["ext", "src/evil.c"]:
        return count, f"native: symlinks leaving the repository must fail, got {walk_errs}"
    count += 1
    if not any("ext: [native-std-bypass]" in e for e in check_native_glue(arepo, {})):
        return count, "native: check_native_glue must report a symlink leaving the repository"
    count += 1
    os.unlink(os.path.join(arepo, "src", "evil.c"))
    os.unlink(os.path.join(arepo, "ext"))
    adv_baseline = format_native_allowlist(scan_native_glue(arepo))
    adv_caps, perr = parse_native_allowlist(adv_baseline, "adv")
    if perr or check_native_glue(arepo, adv_caps) or "mac/My App/Bridge.m:http-client=1\n" not in adv_baseline:
        return count, f"native: an allowlist path with spaces must round-trip, got {adv_baseline!r} / {perr}"
    count += 1
    _, perr = parse_native_allowlist("mac/My App/Bridge.m :http-client=1\n", "adv")
    if len(perr) != 1:
        return count, f"native: a path with trailing spaces must be rejected, got {perr}"
    count += 1
    rc, _ = quiet_main(["--print-native-allowlist", os.path.join(tmp, "no-such-dir")])
    if rc != 2:
        return count, f"native: --print-native-allowlist of a missing directory returned {rc}, want 2"
    count += 1
    return count, None


def run_self_test():
    GOOD_SINGLE_JOB = """name: ci
on:
  push:
    branches: [main]
  pull_request:

concurrency:
  group: ci-${{ github.ref }}
  cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}

jobs:
  linux:
    runs-on: ubuntu-latest
    timeout-minutes: 3
    steps:
      - name: Record job start
        run: echo "JOB_START_EPOCH=$(date +%s)" >> "$GITHUB_ENV"
      - uses: actions/checkout@v4
      - uses: actions/cache/restore@v4
        with:
          path: |
            ~/.cache/pion/cas
            out/pionc
          key: pion-linux-v1
      - name: Build and test
        run: |
          set -eu
          pionc check
          pid=""
          if [ -n "$pid" ]; then wait "$pid"; fi
      - name: Check 60s duration target
        if: always()
        run: |
          ELAPSED=$(( $(date +%s) - JOB_START_EPOCH ))
          if [ "$ELAPSED" -gt 60 ]; then
            echo "::warning title=CI duration > 60s::linux took ${ELAPSED}s"
          fi
"""

    GOOD_NOTARY_AND_REUSABLE = """name: release
on:
  push:
    tags: ['v*']
  workflow_dispatch:

jobs:
  call-shared:
    uses: ./.github/workflows/shared.yml

  macos-release:
    runs-on: macos-15
    timeout-minutes: ${{ (github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')) && 15 || 3 }}
    strategy:
      matrix:
        arch: [arm64]
    steps:
      - name: Record job start
        timeout-minutes: 1
        run: echo "JOB_START_EPOCH=$(date +%s)" >> "$GITHUB_ENV"
      - uses: actions/checkout@v4
        timeout-minutes: 1
      - name: Build and test
        timeout-minutes: 3
        run: pionc test
      - name: Notarize macOS bundle
        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')
        run: xcrun notarytool submit dist/app.zip --wait
      - name: Check 60s duration target
        if: ${{ always() }}
        timeout-minutes: 1
        run: |
          ELAPSED=$(( $(date +%s) - JOB_START_EPOCH ))
          if [ "$ELAPSED" -gt 60 ]; then
            echo "::warning title=CI duration > 60s::macos-release took ${ELAPSED}s"
          fi
"""

    GOOD_SAME_INDENT_SEQ = """name: ci
on:
  push:
    branches:
    - main
  pull_request:

concurrency:
  group: ci-${{ github.ref }}
  cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}

jobs:
  linux:
    runs-on: ubuntu-latest
    timeout-minutes: 3
    steps:
    - name: Record job start
      run: echo "JOB_START_EPOCH=$(date +%s)" >> "$GITHUB_ENV"
    - run: pionc test
    - name: Check 60s duration target
      if: always()
      run: |
        ELAPSED=$(( $(date +%s) - JOB_START_EPOCH ))
        if [ "$ELAPSED" -gt 60 ]; then
          echo "::warning title=CI duration > 60s::linux took ${ELAPSED}s"
        fi
"""

    GOOD_NON_PION_WITH_COMMENT = """name: docs
# mentions pion and pionc and PION_CACHE_DIR only in comments
on:
  pull_request:

concurrency:
  group: docs-${{ github.ref }}
  cancel-in-progress: true

jobs:
  lint:
    runs-on: ubuntu-latest
    timeout-minutes: 2 # pion comment
    steps:
      - name: Record job start
        run: echo "JOB_START_EPOCH=$(date +%s)" >> "$GITHUB_ENV"
      - run: echo "docs ok"
      - name: Check 60s duration target
        if: always()
        run: |
          echo "::warning title=CI duration > 60s::ok"
"""

    NEGATIVE_CASES = [
        (
            "missing-timeout",
            "[timeout]",
            GOOD_SINGLE_JOB.replace("    timeout-minutes: 3\n", ""),
        ),
        (
            "timeout-5",
            "[timeout]",
            GOOD_SINGLE_JOB.replace("timeout-minutes: 3", "timeout-minutes: 5"),
        ),
        (
            "step-timeout-fraction",
            "[timeout]",
            GOOD_SINGLE_JOB.replace("      - name: Build and test\n", "      - name: Build and test\n        timeout-minutes: 0.5\n"),
        ),
        (
            "step-timeout-fraction-expr",
            "[timeout]",
            GOOD_SINGLE_JOB.replace("      - name: Build and test\n", "      - name: Build and test\n        timeout-minutes: ${{ 1.5 }}\n"),
        ),
        (
            "step-timeout-zero-expr",
            "[timeout]",
            GOOD_SINGLE_JOB.replace("      - name: Build and test\n", "      - name: Build and test\n        timeout-minutes: ${{ 0 }}\n"),
        ),
        (
            "timeout-expr-without-allowlist",
            "[timeout]",
            GOOD_NOTARY_AND_REUSABLE,
        ),
        (
            "first-step-conditional-if",
            "[timing]",
            GOOD_SINGLE_JOB.replace(
                "      - name: Record job start\n        run:",
                "      - name: Record job start\n        if: github.event_name == 'workflow_dispatch'\n        run:",
            ),
        ),
        (
            "pr-wrong-default-branch-master",
            "[cache-warm]",
            GOOD_SINGLE_JOB.replace("branches: [main]", "branches: [master]"),
        ),
        (
            "missing-job-start-epoch",
            "[timing]",
            GOOD_SINGLE_JOB.replace("JOB_START_EPOCH", "START_TS"),
        ),
        (
            "job-start-epoch-in-comment",
            "[timing]",
            GOOD_SINGLE_JOB.replace(
                'run: echo "JOB_START_EPOCH=$(date +%s)" >> "$GITHUB_ENV"',
                'run: |\n          # JOB_START_EPOCH=$(date +%s)\n          echo ok',
            ),
        ),
        (
            "missing-if-always",
            "[timing]",
            GOOD_SINGLE_JOB.replace("        if: always()\n", ""),
        ),
        (
            "missing-60s-warning",
            "[timing]",
            GOOD_SINGLE_JOB.replace("CI duration > 60s", "slow job"),
        ),
        (
            "60s-warning-in-comment",
            "[timing]",
            GOOD_SINGLE_JOB.replace(
                'echo "::warning title=CI duration > 60s::linux took ${ELAPSED}s"',
                '# echo "::warning title=CI duration > 60s::linux took ${ELAPSED}s"\n            echo ok',
            ),
        ),
        (
            "matrix-shard-block",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        shard: [0, 1]\n",
            ),
        ),
        (
            "matrix-shard-flow",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy: {matrix: {shard: [0, 1]}}\n",
            ),
        ),
        (
            "matrix-include-shard",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        include:\n          - os: ubuntu-latest\n            shard: 0\n",
            ),
        ),
        (
            "matrix-non-platform-axis",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        lib: [CoreProofs, ProtocolProofs]\n",
            ),
        ),
        (
            "matrix-platform-times-group",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace("    runs-on: ubuntu-latest\n", "    runs-on: ${{ matrix.os }}\n").replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        os: [ubuntu-latest, macos-15]\n        group: [1, 2]\n",
            ),
        ),
        (
            "matrix-include-same-platform-twice",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        include:\n"
                "          - {os: linux, suite: unit}\n          - {os: linux, suite: e2e}\n",
            ),
        ),
        (
            "matrix-targets-on-one-fixed-runner",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        target: [Core, Protocol]\n",
            ),
        ),
        (
            "matrix-object-field-same-runner",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace("    runs-on: ubuntu-latest\n", "    runs-on: ${{ matrix.cfg.os }}\n").replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        cfg:\n"
                "          - {os: ubuntu-latest, lib: CoreProofs}\n          - {os: ubuntu-latest, lib: ProtocolProofs}\n",
            ),
        ),
        (
            # a job runs on a runner carrying all its labels: label order does not make another runner
            "matrix-runner-labels-reordered",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace("    runs-on: ubuntu-latest\n", "    runs-on: ${{ matrix.labels }}\n").replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        labels:\n"
                "          - [self-hosted, linux, x64]\n          - [self-hosted, x64, linux]\n",
            ),
        ),
        (
            "matrix-runner-scalar-vs-one-label-list",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace("    runs-on: ubuntu-latest\n", "    runs-on: ${{ matrix.labels }}\n").replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        labels:\n"
                "          - ubuntu-24.04\n          - [ubuntu-24.04]\n",
            ),
        ),
        (
            "matrix-runner-label-case",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace("    runs-on: ubuntu-latest\n", "    runs-on: ${{ matrix.os }}\n").replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        os: [Ubuntu-24.04, ubuntu-24.04]\n",
            ),
        ),
        (
            "matrix-runs-on-not-resolvable",
            "cannot statically resolve `runs-on`",
            GOOD_SINGLE_JOB.replace("    runs-on: ubuntu-latest\n", "    runs-on: ${{ fromJSON(matrix.labels) }}\n").replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        labels: ['[\"ubuntu-latest\"]', '[\"windows-2025\"]']\n",
            ),
        ),
        (
            "matrix-too-large",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace("    runs-on: ubuntu-latest\n", "    runs-on: ${{ matrix.a }}\n").replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n"
                + "".join(f"        {ax}: [{', '.join(str(i) for i in range(10))}]\n" for ax in "abcde"),
            ),
        ),
        (
            "matrix-not-static",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix: ${{ fromJSON(needs.plan.outputs.matrix) }}\n",
            ),
        ),
        (
            "job-name-shard-suffix",
            "[no-shard]",
            GOOD_SINGLE_JOB.replace("  linux:\n", "  linux-shard-0:\n"),
        ),
        (
            "reusable-job-name-shard-suffix",
            "[no-shard]",
            GOOD_NOTARY_AND_REUSABLE.replace("  call-shared:\n", "  e2e-shard-1:\n"),
        ),
        (
            "pr-without-push",
            "[cache-warm]",
            GOOD_SINGLE_JOB.replace("  push:\n    branches: [main]\n", ""),
        ),
        (
            "pr-with-flow-tag-only-push",
            "[cache-warm]",
            GOOD_SINGLE_JOB.replace("  push:\n    branches: [main]\n", "  push: {tags: ['v*']}\n"),
        ),
        (
            "pr-with-negated-main-branch",
            "[cache-warm]",
            GOOD_SINGLE_JOB.replace("branches: [main]", "branches: ['**', '!main']"),
        ),
        (
            "cache-negation-block",
            "[cache-negation]",
            GOOD_SINGLE_JOB.replace("            out/pionc\n", "            !~/.cache/pion/tmp\n"),
        ),
        (
            "cache-negation-flow",
            "[cache-negation]",
            GOOD_SINGLE_JOB.replace(
                "        with:\n          path: |\n            ~/.cache/pion/cas\n            out/pionc\n          key: pion-linux-v1\n",
                "        with: {path: \"~/.cache/pion/cas\\n!foo\", key: pion-linux-v1}\n",
            ),
        ),
        (
            "trailing-test-and-wait-literal",
            "[shell-wait]",
            GOOD_SINGLE_JOB.replace(
                '          if [ -n "$pid" ]; then wait "$pid"; fi\n',
                '          [ -n "$pid" ] && wait "$pid"\n',
            ),
        ),
        (
            "trailing-test-and-wait-folded",
            "[shell-wait]",
            GOOD_SINGLE_JOB.replace(
                '        run: |\n          set -eu\n          pionc check\n          pid=""\n          if [ -n "$pid" ]; then wait "$pid"; fi\n',
                '        run: >-\n          [ -n "$pid" ] &&\n          wait "$pid"\n',
            ),
        ),
    ]

    with tempfile.TemporaryDirectory(prefix="pion-ci-policy-selftest-") as tmp:
        wf_dir = os.path.join(tmp, ".github", "workflows")
        os.makedirs(wf_dir)

        # 1. Positive fixtures (strict default mode: no allowlists)
        positives = (
            ("good-single.yml", GOOD_SINGLE_JOB),
            ("good-same-indent.yml", GOOD_SAME_INDENT_SEQ),
            ("good-non-pion-comment.yml", GOOD_NON_PION_WITH_COMMENT),
            (
                "good-matrix-per-os.yml",
                GOOD_SINGLE_JOB.replace("    runs-on: ubuntu-latest\n", "    runs-on: ${{ matrix.os }}\n").replace(
                    "    timeout-minutes: 3\n",
                    "    timeout-minutes: 3\n    strategy:\n      matrix:\n        os: [ubuntu-latest, macos-15, windows-2025]\n",
                ),
            ),
            (
                "good-matrix-include-per-runner.yml",
                GOOD_SINGLE_JOB.replace("    runs-on: ubuntu-latest\n", "    runs-on: ${{ matrix.image }}\n").replace(
                    "    timeout-minutes: 3\n",
                    "    timeout-minutes: 3\n    strategy:\n      matrix:\n        include:\n"
                    "          - {name: linux-x64, image: ubuntu-24.04, mamba: linux-64}\n"
                    "          - {name: macos-arm64, image: macos-15, mamba: osx-arm64}\n",
                ),
            ),
            (
                "good-matrix-bracket-runner.yml",
                GOOD_SINGLE_JOB.replace("    runs-on: ubuntu-latest\n", "    runs-on: ${{ matrix['image'] }}\n").replace(
                    "    timeout-minutes: 3\n",
                    "    timeout-minutes: 3\n    strategy:\n      matrix:\n        image: [ubuntu-24.04, windows-2025]\n",
                ),
            ),
            (
                "good-matrix-object-field-runner.yml",
                GOOD_SINGLE_JOB.replace("    runs-on: ubuntu-latest\n", "    runs-on: ${{ matrix.cfg.os }}\n").replace(
                    "    timeout-minutes: 3\n",
                    "    timeout-minutes: 3\n    strategy:\n      matrix:\n        cfg:\n"
                    "          - {os: ubuntu-latest, triple: x86_64-linux}\n          - {os: macos-15, triple: aarch64-darwin}\n",
                ),
            ),
            (
                "good-matrix-one-job.yml",
                GOOD_SINGLE_JOB.replace(
                    "    timeout-minutes: 3\n",
                    "    timeout-minutes: 3\n    strategy:\n      matrix:\n        lib: [CoreProofs]\n",
                ),
            ),
        )
        for name, body in positives:
            p = os.path.join(wf_dir, name)
            with open(p, "w", encoding="utf-8") as f:
                f.write(body)
            errs = check_workflow_file(p, {})
            if errs:
                print(f"SELF-TEST FAIL (expected pass for {name}):", file=sys.stderr)
                for e in errs:
                    print(f"  {e}", file=sys.stderr)
                return 1

        # 2. Negative fixtures (strict default mode)
        for case_name, expected_tag, body in NEGATIVE_CASES:
            p = os.path.join(wf_dir, f"bad-{case_name}.yml")
            with open(p, "w", encoding="utf-8") as f:
                f.write(body)
            errs = check_workflow_file(p, {})
            if not any(expected_tag in e for e in errs):
                print(
                    f"SELF-TEST FAIL (case {case_name}: expected {expected_tag}, got {errs})",
                    file=sys.stderr,
                )
                return 1

        # 3. Explicit --allow-notarize-timeout positive & negative fixtures
        notary_p = os.path.join(wf_dir, "good-notary.yml")
        with open(notary_p, "w", encoding="utf-8") as f:
            f.write(GOOD_NOTARY_AND_REUSABLE)
        errs = check_workflow_file(
            notary_p, {}, allow_notarize_timeouts={"good-notary.yml:macos-release"}
        )
        if errs:
            print(f"SELF-TEST FAIL (good-notary.yml with allowlist): {errs}", file=sys.stderr)
            return 1
        # The notarization step: a single `xcrun notarytool submit ... --wait`, on one line or YAML-folded.
        notary_positive = [
            ("good-notary-folded.yml",
             "run: >-\n          xcrun notarytool submit dist/app.zip\n          --keychain-profile ci\n          --wait"),
            ("good-notary-env-args.yml",
             "env:\n          APP_ZIP: dist/app.zip\n          PROFILE: ci\n"
             "        run: xcrun notarytool submit \"$APP_ZIP\" --keychain-profile \"${PROFILE}\" --wait"),
            # what the other steps do to the machine is not checked: an Xcode selected for the job, a tool
            # added to $GITHUB_PATH (both ordinary in a macOS release job)
            ("good-notary-xcode-and-path.yml",
             "run: xcrun notarytool submit dist/app.zip --wait"),
            # the app, stapled, then the DMG built from it: two submits, each a step of its own
            ("good-notary-app-then-dmg.yml",
             "run: xcrun notarytool submit dist/app.zip --wait\n"
             "      - name: Staple the app and build the DMG\n"
             "        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n"
             "        timeout-minutes: 3\n"
             "        run: xcrun stapler staple dist/App.app && ./make-dmg.sh\n"
             "      - name: Notarize the DMG\n"
             "        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n"
             "        run: xcrun notarytool submit dist/App.dmg --wait"),
        ]
        notary_positive_bodies = {
            "good-notary-xcode-and-path.yml": lambda b: b.replace(
                "    strategy:\n",
                "    env:\n      DEVELOPER_DIR: /Applications/Xcode_16.4.app/Contents/Developer\n    strategy:\n",
            ).replace("        run: pionc test", "        run: |\n          pionc test\n          echo \"$PWD/tools/bin\" >> \"$GITHUB_PATH\""),
        }
        for fname, run_line in notary_positive:
            fp = os.path.join(wf_dir, fname)
            with open(fp, "w", encoding="utf-8") as f:
                body = GOOD_NOTARY_AND_REUSABLE.replace("run: xcrun notarytool submit dist/app.zip --wait", run_line)
                f.write(notary_positive_bodies.get(fname, lambda b: b)(body))
            errs = check_workflow_file(fp, {}, allow_notarize_timeouts={f"{fname}:macos-release"})
            if errs:
                print(f"SELF-TEST FAIL ({fname}: should pass): {errs}", file=sys.stderr)
                return 1

        NOTARY_NEGATIVES = [
            (
                "notary-no-fallback-3",
                GOOD_NOTARY_AND_REUSABLE.replace("&& 15 || 3", "&& 15 || 5"),
            ),
            (
                "notary-always-true-5-or-3",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "(github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')) && 15 || 3",
                    "5 || 3",
                ),
            ),
            (
                "notary-pr-predicate",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "github.event_name == 'workflow_dispatch'",
                    "github.event_name == 'pull_request'",
                ),
            ),
            (
                "notary-only-first-step-timeout",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "      - name: Record job start\n        run:",
                    "      - name: Record job start\n        timeout-minutes: 3\n        run:",
                ).replace(
                    "        timeout-minutes: 3\n        run: pionc test",
                    "        run: pionc test",
                ),
            ),
            (
                "notary-uses-step-only",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "      - uses: actions/checkout@v4",
                    "      - uses: actions/checkout@v4\n        timeout-minutes: 3",
                ).replace(
                    "        timeout-minutes: 3\n        run: pionc test",
                    "        run: pionc test",
                ),
            ),
            (
                "notary-untimed-pionc-test-alongside-timed-echo",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "      - name: Build and test\n        timeout-minutes: 3\n        run: pionc test",
                    "      - name: Placeholder\n        timeout-minutes: 3\n        run: echo ok\n      - name: Build and test\n        run: pionc test",
                ),
            ),
            (
                "notary-allowance-without-notarytool",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "run: xcrun notarytool submit dist/app.zip --wait",
                    "run: bash scripts/upload-release.sh dist/app.zip",
                ),
            ),
            (
                # (a script that only prints the words: scripts are not read)
                "notary-python-script",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "run: xcrun notarytool submit dist/app.zip --wait",
                    "run: python3 release.py",
                ),
            ),
            (
                "notary-heredoc-example",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "run: xcrun notarytool submit dist/app.zip --wait",
                    "run: |\n          cat <<'EOF'\n          xcrun notarytool submit dist/app.zip --wait\n          EOF",
                ),
            ),
            (
                "notary-echo-only",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "run: xcrun notarytool submit dist/app.zip --wait",
                    "run: echo \"notarytool unavailable\"",
                ),
            ),
            (
                "notary-then-build",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "run: xcrun notarytool submit dist/app.zip --wait",
                    "run: xcrun notarytool submit dist/app.zip --wait && ./build.sh",
                ),
            ),
            (
                "notary-substitution",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "run: xcrun notarytool submit dist/app.zip --wait",
                    "run: xcrun notarytool submit \"$(./package.sh)\" --wait",
                ),
            ),
            (
                "notary-step-not-gated",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait",
                    "        run: xcrun notarytool submit dist/app.zip --wait",
                ),
            ),
            (
                # a second submit whose step breaks a rule the first one keeps
                "notary-second-submit-continue-on-error",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "      - name: Check 60s duration target\n",
                    "      - name: Notarize the DMG\n"
                    "        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n"
                    "        continue-on-error: true\n"
                    "        run: xcrun notarytool submit dist/App.dmg --wait\n      - name: Check 60s duration target\n",
                ),
            ),
            (
                # the staple between two submits is not a submit: it keeps its own limit
                "notary-untimed-staple-between-submits",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "      - name: Check 60s duration target\n",
                    "      - name: Staple\n"
                    "        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n"
                    "        run: xcrun stapler staple dist/App.app\n"
                    "      - name: Notarize the DMG\n"
                    "        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n"
                    "        run: xcrun notarytool submit dist/App.dmg --wait\n      - name: Check 60s duration target\n",
                ),
            ),
            (
                # a second submit on a narrower condition than the job's long limit
                "notary-two-steps",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "      - name: Check 60s duration target\n",
                    "      - name: Notarize again\n        if: startsWith(github.ref, 'refs/tags/')\n"
                    "        run: xcrun notarytool submit dist/other.zip --wait\n      - name: Check 60s duration target\n",
                ),
            ),
            (
                # a gated step beside the notarization step keeps its own limit
                "notary-gated-staple-untimed",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "      - name: Check 60s duration target\n",
                    "      - name: Staple\n        if: startsWith(github.ref, 'refs/tags/')\n"
                    "        run: xcrun stapler staple dist/App.app\n      - name: Check 60s duration target\n",
                ),
            ),
            (
                # the job gets the long limit on a dispatch run too, the notarization step only on a tag
                "notary-job-condition-wider-than-step",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait",
                    "        if: startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait",
                ),
            ),
            (
                "notary-shell-syntax-only",
                GOOD_NOTARY_AND_REUSABLE.replace("        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait", "        shell: bash -n {0}\n        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait"),
            ),
            (
                "notary-shell-from-job-defaults",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "    strategy:\n", "    defaults:\n      run:\n        shell: bash -n {0}\n    strategy:\n"
                ),
            ),
            (
                "notary-continue-on-error",
                GOOD_NOTARY_AND_REUSABLE.replace("        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait", "        continue-on-error: true\n        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait"),
            ),
            (
                "notary-step-env-path",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait",
                    "        env:\n          PATH: ./fake-bin\n        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait".replace("dist/app.zip --wait", "dist/app.zip --wait \"$PATH\""),
                ),
            ),
            (
                "notary-step-env-unused",
                GOOD_NOTARY_AND_REUSABLE.replace("        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait", "        env:\n          NOTARY_SKIP: '1'\n        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait"),
            ),
            (
                "notary-help",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "run: xcrun notarytool submit dist/app.zip --wait", "run: xcrun notarytool submit dist/app.zip --wait --help"
                ),
            ),
            (
                "notary-no-file",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "run: xcrun notarytool submit dist/app.zip --wait", "run: xcrun notarytool submit --keychain-profile ci --wait"
                ),
            ),
            (
                "notary-env-expression",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "run: xcrun notarytool submit dist/app.zip --wait",
                    'env: ${{ fromJSON(\'{"UNUSED":"example"}\') }}\n        run: xcrun notarytool submit dist/app.zip --wait',
                ),
            ),
            (
                # the shell drops only backslash-newline: `dist/app.zip--wait` would be one word, no --wait
                "notary-backslash-continuation",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "run: xcrun notarytool submit dist/app.zip --wait",
                    "run: |\n          xcrun notarytool submit dist/app.zip\\\n          --wait",
                ),
            ),
            (
                "notary-missing-gated-step",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "      - name: Notarize macOS bundle\n        if: github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait\n",
                    "",
                ),
            ),
        ]
        for case_name, body in NOTARY_NEGATIVES:
            p = os.path.join(wf_dir, f"bad-{case_name}.yml")
            with open(p, "w", encoding="utf-8") as f:
                f.write(body)
            errs = check_workflow_file(
                p, {}, allow_notarize_timeouts={f"bad-{case_name}.yml:macos-release"}
            )
            if not any("[timeout]" in e for e in errs):
                print(
                    f"SELF-TEST FAIL (notary case {case_name}: expected [timeout], got {errs})",
                    file=sys.stderr,
                )
                return 1

        # 4. Default branch detection must NEVER treat local feature branch HEAD as default branch
        feat_repo = os.path.join(tmp, "feat-repo")
        os.makedirs(feat_repo)
        subprocess.run(["git", "init", "-q", "-b", "ci/feature-branch", feat_repo], check=True)
        detected = detect_default_branch(feat_repo)
        if detected != "main":
            print(
                f"SELF-TEST FAIL (feature branch without origin/HEAD detected '{detected}', expected 'main')",
                file=sys.stderr,
            )
            return 1

        # 5. Legacy shard allowlist with max-total cap
        legacy_4 = os.path.join(wf_dir, "legacy.yml")
        with open(legacy_4, "w", encoding="utf-8") as f:
            f.write(
                GOOD_SINGLE_JOB.replace(
                    "    timeout-minutes: 3\n",
                    "    timeout-minutes: 3\n    strategy:\n      matrix:\n        shard: [0, 1, 2, 3]\n",
                )
            )
        if not check_workflow_file(legacy_4, {}):
            print("SELF-TEST FAIL (legacy.yml should fail without allowlist)", file=sys.stderr)
            return 1
        errs = check_workflow_file(legacy_4, {"legacy.yml:linux": 4})
        if errs:
            print(f"SELF-TEST FAIL (legacy.yml should pass with cap=4): {errs}", file=sys.stderr)
            return 1

        # Expanding 4 -> 5 shards must be rejected against cap=4
        with open(legacy_4, "w", encoding="utf-8") as f:
            f.write(
                GOOD_SINGLE_JOB.replace(
                    "    timeout-minutes: 3\n",
                    "    timeout-minutes: 3\n    strategy:\n      matrix:\n        shard: [0, 1, 2, 3, 4]\n",
                )
            )
        errs_5 = check_workflow_file(legacy_4, {"legacy.yml:linux": 4})
        if not any("[no-shard]" in e and "exceeding allowlist cap of 4" in e for e in errs_5):
            print(f"SELF-TEST FAIL (5 shards must exceed cap=4, got {errs_5})", file=sys.stderr)
            return 1

        # Cartesian expansion 4 x 2 = 8 total jobs must be rejected against cap=4
        with open(legacy_4, "w", encoding="utf-8") as f:
            f.write(
                GOOD_SINGLE_JOB.replace(
                    "    timeout-minutes: 3\n",
                    "    timeout-minutes: 3\n    strategy:\n      matrix:\n        shard: [0, 1, 2, 3]\n        slice: [a, b]\n",
                )
            )
        errs_8 = check_workflow_file(legacy_4, {"legacy.yml:linux": 4})
        if not any("[no-shard]" in e and "expands to 8 total" in e for e in errs_8):
            print(f"SELF-TEST FAIL (4x2=8 must exceed cap=4, got {errs_8})", file=sys.stderr)
            return 1

        # The cap holds whatever the axes are called, and a dynamic matrix cannot be counted against it
        with open(legacy_4, "w", encoding="utf-8") as f:
            f.write(GOOD_SINGLE_JOB.replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix:\n        lib: [Core, Protocol, Runtime]\n",
            ))
        errs_lib = check_workflow_file(legacy_4, {"legacy.yml:linux": 2})
        if not any("[no-shard]" in e and "expands to 3 total" in e for e in errs_lib):
            print(f"SELF-TEST FAIL (3 lib jobs must exceed cap=2, got {errs_lib})", file=sys.stderr)
            return 1
        with open(legacy_4, "w", encoding="utf-8") as f:
            f.write(GOOD_SINGLE_JOB.replace(
                "    timeout-minutes: 3\n",
                "    timeout-minutes: 3\n    strategy:\n      matrix: ${{ fromJSON(needs.plan.outputs.matrix) }}\n",
            ))
        errs_dyn = check_workflow_file(legacy_4, {"legacy.yml:linux": 2})
        if not any("[no-shard]" in e and "legacy cap of 2" in e for e in errs_dyn):
            print(f"SELF-TEST FAIL (dynamic matrix must fail against a cap, got {errs_dyn})", file=sys.stderr)
            return 1

        # 6. YAML anchors (&name) and aliases (*name) matching GitHub Actions real usage
        anchor_good = os.path.join(wf_dir, "good-anchors.yml")
        with open(anchor_good, "w", encoding="utf-8") as f:
            f.write(
                "name: anchored-ci\n"
                "on:\n"
                "  push:\n"
                "    branches: [&main-br main]\n"
                "  pull_request:\n"
                "    branches: [*main-br]\n"
                "concurrency: {group: 'ci-${{ github.ref }}', cancel-in-progress: false}\n"
                "jobs:\n"
                "  build:\n"
                "    timeout-minutes: &job-timeout 3\n"
                "    runs-on: ubuntu-latest\n"
                "    env: &r2-update-config\n"
                "      R2_BUCKET: releases\n"
                "      R2_PREFIX: stable\n"
                "    steps:\n"
                "      - &start-step\n"
                "        name: Record job start\n"
                "        run: echo \"JOB_START_EPOCH=$(date +%s)\" >> \"$GITHUB_ENV\"\n"
                "      - &checkout-step\n"
                "        uses: actions/checkout@v4\n"
                "      - run: echo ok\n"
                "      - &dur-step\n"
                "        name: Check 60s duration target\n"
                "        if: always()\n"
                "        run: |\n"
                "          ELAPSED=$(( $(date +%s) - JOB_START_EPOCH ))\n"
                "          if [ \"$ELAPSED\" -gt 60 ]; then echo \"::warning title=CI duration > 60s::took ${ELAPSED}s\"; fi\n"
                "  verify:\n"
                "    timeout-minutes: *job-timeout\n"
                "    runs-on: ubuntu-latest\n"
                "    env: *r2-update-config\n"
                "    steps:\n"
                "      - *start-step\n"
                "      - *checkout-step\n"
                "      - run: echo ok\n"
                "      - *dur-step\n"
            )
        errs_anc_good = check_workflow_file(anchor_good, {})
        if errs_anc_good:
            print(f"SELF-TEST FAIL (good-anchors.yml should pass): {errs_anc_good}", file=sys.stderr)
            return 1

        # Anchored policy violation (excessive timeout reused via alias) must still be caught
        anchor_bad_timeout = os.path.join(wf_dir, "bad-anchor-timeout.yml")
        with open(anchor_bad_timeout, "w", encoding="utf-8") as f:
            f.write(
                "name: anchored-bad\n"
                "on:\n"
                "  pull_request:\n"
                "jobs:\n"
                "  first:\n"
                "    timeout-minutes: &slow-to 20\n"
                "    runs-on: ubuntu-latest\n"
                "    steps:\n"
                "      - name: Record job start\n"
                "        run: echo \"JOB_START_EPOCH=$(date +%s)\" >> \"$GITHUB_ENV\"\n"
                "      - run: echo ok\n"
                "      - name: Check 60s duration target\n"
                "        if: always()\n"
                "        run: echo \"::warning title=CI duration > 60s::slow\"\n"
                "  second:\n"
                "    timeout-minutes: *slow-to\n"
                "    runs-on: ubuntu-latest\n"
                "    steps:\n"
                "      - name: Record job start\n"
                "        run: echo \"JOB_START_EPOCH=$(date +%s)\" >> \"$GITHUB_ENV\"\n"
                "      - run: echo ok\n"
                "      - name: Check 60s duration target\n"
                "        if: always()\n"
                "        run: echo \"::warning title=CI duration > 60s::slow\"\n"
            )
        errs_anc_bad = check_workflow_file(anchor_bad_timeout, {})
        if sum(1 for e in errs_anc_bad if "[timeout]" in e) < 2:
            print(f"SELF-TEST FAIL (bad-anchor-timeout must trigger [timeout] on both jobs, got {errs_anc_bad})", file=sys.stderr)
            return 1

        # Fail-closed negative anchor/alias/merge/key/DoS cases
        anchor_fail_cases = [
            (
                "bad-anchor-undef.yml",
                "undefined YAML alias",
                "name: u\non:\n  pull_request:\njobs:\n  b:\n    env: *missing-anchor\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n",
            ),
            (
                "bad-anchor-dup-nested.yml",
                "duplicate YAML anchor",
                "name: d\non:\n  pull_request:\njobs:\n  a: &j\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    env:\n      X: &j 20\n    steps:\n      - run: echo ok\n  b: *j\n",
            ),
            (
                "bad-anchor-cyclic.yml",
                "cyclic YAML alias",
                "name: c\non:\n  pull_request:\njobs:\n  b:\n    env: &loop\n      SELF: *loop\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n",
            ),
            (
                "bad-merge-key.yml",
                "unsupported YAML merge key",
                "name: m\non:\n  pull_request:\njobs:\n  a:\n    env: &e\n      A: 1\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n  b:\n    env:\n      <<: *e\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n",
            ),
            (
                "bad-key-anchor-block.yml",
                "unsupported anchor/alias/tag on mapping key",
                "name: kb\non:\n  pull_request:\njobs:\n  b:\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    &s strategy:\n      matrix:\n        shard: [0, 1]\n    steps:\n      - run: echo ok\n",
            ),
            (
                "bad-key-anchor-flow.yml",
                "unsupported anchor/alias/tag on mapping key",
                "name: kf\non:\n  pull_request:\njobs:\n  b:\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    strategy: {matrix: {&k shard: [0, 1]}}\n    steps:\n      - run: echo ok\n",
            ),
            (
                "bad-seq-inline-anchor.yml",
                "unsupported inline YAML anchor",
                "name: si\non:\n  pull_request:\njobs:\n  b:\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps:\n      - &s1 run: echo ok\n",
            ),
            (
                "bad-billion-laughs.yml",
                "alias expansion limit exceeded",
                "name: bl\non:\n  pull_request:\njobs:\n  b:\n    env:\n      a: &a [x, x, x, x, x, x, x, x, x, x]\n      b: &b [*a, *a, *a, *a, *a, *a, *a, *a, *a, *a]\n      c: &c [*b, *b, *b, *b, *b, *b, *b, *b, *b, *b]\n      d: &d [*c, *c, *c, *c, *c, *c, *c, *c, *c, *c]\n      e: &e [*d, *d, *d, *d, *d, *d, *d, *d, *d, *d]\n      f: &f [*e, *e, *e, *e, *e, *e, *e, *e, *e, *e]\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n",
            ),
            (
                "bad-flow-seq-multi-colon.yml",
                "expected ',' or ']' in flow sequence",
                "name: mc\non:\n  pull_request:\njobs:\n  b:\n    env:\n      x: [a: b: c]\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n",
            ),
            (
                "bad-flow-seq-anchored-key.yml",
                "unsupported complex/anchored/aliased mapping key in flow sequence",
                "name: ak\non:\n  pull_request:\njobs:\n  b:\n    env:\n      x: [&k a: b]\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n",
            ),
            (
                "bad-flow-seq-merge-key.yml",
                "unsupported YAML merge key '<<'",
                "name: mk\non:\n  pull_request:\njobs:\n  b:\n    env:\n      base: &base {k: v}\n      x: [<<: *base]\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n",
            ),
            (
                "case-explicit-q-seq.yml",
                "unsupported explicit YAML mapping key indicator '?'",
                "name: eqs\non:\n  pull_request:\njobs:\n  b:\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps: [? run : echo ok]\n",
            ),
            (
                "case-explicit-q-map.yml",
                "unsupported explicit YAML mapping key indicator '?'",
                "name: eqm\non:\n  pull_request:\njobs:\n  b:\n    env: {? k : v}\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n",
            ),
        ]
        # Verify YAML 1.2 single-pair inline mappings inside flow sequences ([a: b], ["a": 1], URLs preserved)
        flow_pair_doc = parse_yaml(
            "a: [k: v, 'q': 1, \"dq\": [2, 3], empty:, url: https://example.com/a:b, bare_url, https://x.test/p, ver: ubuntu:22.04]\n"
            "b: [first: &v 42, second: *v]\n"
        )
        expected_flow_pair = {
            "a": [
                {"k": "v"},
                {"q": "1"},
                {"dq": ["2", "3"]},
                {"empty": None},
                {"url": "https://example.com/a:b"},
                "bare_url",
                "https://x.test/p",
                {"ver": "ubuntu:22.04"},
            ],
            "b": [{"first": "42"}, {"second": "42"}],
        }
        if flow_pair_doc != expected_flow_pair:
            print(
                f"SELF-TEST FAIL (flow-sequence inline mapping mismatch: got {flow_pair_doc!r}, want {expected_flow_pair!r})",
                file=sys.stderr,
            )
            return 1
        # Policy bypass guard: use neutral filenames and assert exact policy rule tags!
        bypass_path = os.path.join(wf_dir, "case_flow_policy_a.yml")
        with open(bypass_path, "w", encoding="utf-8") as f:
            f.write(
                "name: fsw\non:\n  pull_request:\njobs:\n  b:\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    steps: [run: \"[ -n x ] && wait\"]\n"
            )
        errs_fsw = check_workflow_file(bypass_path, {})
        if not any("[shell-wait]" in e for e in errs_fsw):
            print(
                f"SELF-TEST FAIL (flow-sequence [run: '[ -n x ] && wait'] must trigger [shell-wait], got {errs_fsw})",
                file=sys.stderr,
            )
            return 1
        bypass_mat_path = os.path.join(wf_dir, "case_flow_policy_b.yml")
        with open(bypass_mat_path, "w", encoding="utf-8") as f:
            f.write(
                "name: fms\non:\n  pull_request:\njobs:\n  b:\n    timeout-minutes: 3\n    runs-on: ubuntu-latest\n    strategy:\n      matrix:\n        include: [shard: 0, shard: 1]\n    steps:\n      - run: echo ok\n"
            )
        errs_fms = check_workflow_file(bypass_mat_path, {})
        if not any("[no-shard]" in e for e in errs_fms):
            print(
                f"SELF-TEST FAIL (flow-sequence include: [shard: 0, shard: 1] must trigger [no-shard], got {errs_fms})",
                file=sys.stderr,
            )
            return 1
        for fname, expect_sub, body in anchor_fail_cases:
            fpath = os.path.join(wf_dir, fname)
            with open(fpath, "w", encoding="utf-8") as f:
                f.write(body)
            errs_fc = check_workflow_file(fpath, {})
            if not any("YAML parse error" in e and expect_sub in e for e in errs_fc):
                print(
                    f"SELF-TEST FAIL ({fname} must trigger YAML parse error containing {expect_sub!r}, got {errs_fc})",
                    file=sys.stderr,
                )
                return 1

        # 7. Org-wide rules: concurrency, concurrency-main, ImageVersion, CLI profile flags, PR cache save
        conc_block = (
            "concurrency:\n  group: ci-${{ github.ref }}\n"
            "  cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}\n"
        )
        mac_job = GOOD_SINGLE_JOB.replace("runs-on: ubuntu-latest", "runs-on: macos-15")
        mac_matrix_job = GOOD_SINGLE_JOB.replace(
            "    runs-on: ubuntu-latest\n",
            "    runs-on: ${{ matrix.os }}\n    strategy:\n      matrix:\n        os: [ubuntu-latest, macos-15]\n",
        )
        img_out_step = (
            "      - name: Cache keys\n"
            "        id: k\n"
            "        run: echo \"img=$ImageVersion\" >> \"$GITHUB_OUTPUT\"\n"
            "      - name: Build and test\n"
        )
        org_negatives = [
            ("conc-missing", "[concurrency]", GOOD_SINGLE_JOB.replace(conc_block, ""), {}),
            (
                "conc-pr-only-missing",
                "[concurrency]",
                GOOD_SINGLE_JOB.replace("  push:\n    branches: [main]\n", "  push:\n    branches: [main]\n  pull_request_target:\n    types: [opened]\n").replace(conc_block, ""),
                {},
            ),
            (
                "conc-string-form",
                "[concurrency]",
                GOOD_SINGLE_JOB.replace(conc_block, "concurrency: ci-${{ github.ref }}\n"),
                {},
            ),
            (
                "conc-empty-group",
                "[concurrency]",
                GOOD_SINGLE_JOB.replace("  group: ci-${{ github.ref }}\n", "  group: ''\n"),
                {},
            ),
            (
                "conc-no-cancel",
                "[concurrency]",
                GOOD_SINGLE_JOB.replace("  cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}\n", ""),
                {},
            ),
            (
                "conc-branch-push-only",
                "[concurrency]",
                GOOD_SINGLE_JOB.replace("  pull_request:\n", "").replace(conc_block, ""),
                {},
            ),
            (
                "conc-main-true",
                "[concurrency-main]",
                GOOD_SINGLE_JOB.replace("${{ github.ref != 'refs/heads/main' }}", "true"),
                {},
            ),
            (
                "conc-main-expr-true",
                "[concurrency-main]",
                GOOD_SINGLE_JOB.replace("${{ github.ref != 'refs/heads/main' }}", "${{ true }}"),
                {},
            ),
            (
                "conc-main-wrong-branch",
                "[concurrency-main]",
                GOOD_SINGLE_JOB.replace("refs/heads/main' }}", "refs/heads/master' }}"),
                {},
            ),
            (
                "conc-main-or-bypass",
                "[concurrency-main]",
                GOOD_SINGLE_JOB.replace(
                    "${{ github.ref != 'refs/heads/main' }}",
                    "${{ github.ref != 'refs/heads/main' || true }}",
                ),
                {},
            ),
            (
                "conc-main-and-without-guard",
                "[concurrency-main]",
                GOOD_SINGLE_JOB.replace(
                    "${{ github.ref != 'refs/heads/main' }}",
                    "${{ github.workflow == 'ci' && github.event_name != 'schedule' }}",
                ),
                {},
            ),
            (
                "conc-main-unfiltered-push",
                "[concurrency-main]",
                GOOD_SINGLE_JOB.replace("  push:\n    branches: [main]\n", "  push:\n").replace(
                    "${{ github.ref != 'refs/heads/main' }}", "true"
                ),
                {},
            ),
            (
                "mac-key-image-version",
                "[macos-image-version]",
                mac_job.replace("key: pion-linux-v1", "key: pion-mac-${{ steps.k.outputs.ImageVersion }}"),
                {},
            ),
            (
                "mac-restore-keys-image-version",
                "[macos-image-version]",
                mac_job.replace(
                    "key: pion-linux-v1",
                    "key: pion-mac-v1\n          restore-keys: |\n            pion-mac-${{ steps.k.outputs.image }}-ImageVersion-",
                ),
                {},
            ),
            (
                "mac-run-image-version-output",
                "[macos-image-version]",
                mac_job.replace("      - name: Build and test\n", img_out_step),
                {},
            ),
            (
                "mac-matrix-run-image-version-env",
                "[macos-image-version]",
                mac_matrix_job.replace(
                    "      - name: Build and test\n",
                    img_out_step.replace("$GITHUB_OUTPUT", "$GITHUB_ENV"),
                ),
                {},
            ),
            (
                "mac-run-image-version-via-var",
                "[macos-image-version]",
                mac_job.replace(
                    "      - name: Build and test\n",
                    "      - name: Cache keys\n"
                    "        run: |\n"
                    "          img=\"${ImageVersion:-${VERSION_ID:-unknown}}\"\n"
                    "          key=\"mac-$img\"\n"
                    "          echo \"image_ver=${key}\" >> \"$GITHUB_OUTPUT\"\n"
                    "      - name: Build and test\n",
                ),
                {},
            ),
            (
                "empty-env-image-version-linux",
                "[empty-env-image-version]",
                GOOD_SINGLE_JOB.replace("key: pion-linux-v1", "key: pion-linux-${{ env.ImageVersion }}"),
                {},
            ),
            (
                "empty-env-image-version-index",
                "[empty-env-image-version]",
                GOOD_SINGLE_JOB.replace("key: pion-linux-v1", "key: pion-linux-${{ env['ImageVersion'] }}"),
                {},
            ),
            (
                "max-timeout-5-rejects-6",
                "[timeout]",
                GOOD_SINGLE_JOB.replace("timeout-minutes: 3", "timeout-minutes: 6"),
                {"max_timeout": 5},
            ),
            (
                "pr-cache-save-combined",
                "[pr-cache-save]",
                GOOD_SINGLE_JOB.replace("uses: actions/cache/restore@v4", "uses: actions/cache@v4"),
                {"forbid_pr_cache_save": True},
            ),
            (
                "pr-cache-save-unguarded",
                "[pr-cache-save]",
                GOOD_SINGLE_JOB.replace("uses: actions/cache/restore@v4", "uses: actions/cache/save@v4"),
                {"forbid_pr_cache_save": True},
            ),
            (
                "pr-cache-save-or-guard",
                "[pr-cache-save]",
                GOOD_SINGLE_JOB.replace(
                    "      - uses: actions/cache/restore@v4\n",
                    "      - uses: actions/cache/save@v4\n        if: github.ref == 'refs/heads/main' || always()\n",
                ),
                {"forbid_pr_cache_save": True},
            ),
            (
                "pr-cache-save-event-name-guard",
                "[pr-cache-save]",
                GOOD_SINGLE_JOB.replace(
                    "      - uses: actions/cache/restore@v4\n",
                    "      - uses: actions/cache/save@v4\n        if: github.event_name != 'pull_request'\n",
                ),
                {"forbid_pr_cache_save": True},
            ),
            (
                "pr-cache-save-push-guard",
                "[pr-cache-save]",
                GOOD_SINGLE_JOB.replace(
                    "      - uses: actions/cache/restore@v4\n",
                    "      - uses: actions/cache/save@v4\n        if: github.event_name == 'push'\n",
                ),
                {"forbid_pr_cache_save": True},
            ),
            (
                "mac-run-image-version-inline-assign",
                "[macos-image-version]",
                mac_job.replace(
                    "      - name: Build and test\n",
                    "      - name: Cache keys\n"
                    "        run: |\n"
                    "          if [ -n \"${ImageVersion:-}\" ]; then img=\"$ImageVersion\"; else img=own; fi\n"
                    "          echo \"img=$img\" >> \"$GITHUB_OUTPUT\"\n"
                    "      - name: Build and test\n",
                ),
                {},
            ),
            (
                "mac-run-image-version-heredoc",
                "[macos-image-version]",
                mac_job.replace(
                    "      - name: Build and test\n",
                    "      - name: Cache keys\n"
                    "        run: |\n"
                    "          cat <<EOF >> \"$GITHUB_OUTPUT\"\n"
                    "          img=$ImageVersion\n"
                    "          EOF\n"
                    "      - name: Build and test\n",
                ),
                {},
            ),
            (
                "notary-fallback-above-max",
                "[timeout]",
                GOOD_NOTARY_AND_REUSABLE.replace("&& 15 || 3", "&& 15 || 6"),
                {"allow_notarize_timeouts": {"bad-notary-fallback-above-max.yml:macos-release"}, "max_timeout": 5},
            ),
            (
                "pr-cache-save-rust-target",
                "[pr-cache-save]",
                GOOD_SINGLE_JOB.replace("uses: actions/cache/restore@v4", "uses: actions/cache@v4").replace(
                    "            ~/.cache/pion/cas\n            out/pionc\n", "            ~/.cargo/registry\n            target\n"
                ),
                {"forbid_pr_cache_save": True},
            ),
            (
                "pr-cache-save-playwright",
                "[pr-cache-save]",
                GOOD_SINGLE_JOB.replace("uses: actions/cache/restore@v4", "uses: actions/cache/save@v4").replace(
                    "            ~/.cache/pion/cas\n", "            ~/.cache/ms-playwright\n"
                ),
                {"forbid_pr_cache_save": True},
            ),
        ]
        setup_pion_step = (
            "      - uses: AFK-surf/pion/.github/actions/setup-pion@0123456789abcdef0123456789abcdef01234567\n"
            "        with:\n"
            "          mode: save\n"
        )
        setup_pion_job = GOOD_SINGLE_JOB.replace(
            "      - name: Check 60s duration target\n", setup_pion_step + "      - name: Check 60s duration target\n"
        )
        org_negatives += [
            (
                "pr-cache-save-setup-pion-save-on-pr",
                "[pr-cache-save]",
                setup_pion_job.replace("          mode: save\n", "          mode: save\n          save-on-pr: true\n"),
                {"forbid_pr_cache_save": True},
            ),
            (
                "pr-cache-save-local-setup-pion-yes",
                "[pr-cache-save]",
                setup_pion_job.replace(
                    "AFK-surf/pion/.github/actions/setup-pion@0123456789abcdef0123456789abcdef01234567", "./.github/actions/setup-pion"
                ).replace("          mode: save\n", "          mode: save\n          save-on-pr: 'yes'\n"),
                {"forbid_pr_cache_save": True},
            ),
            (
                "pr-cache-save-setup-pion-on",
                "[pr-cache-save]",
                setup_pion_job.replace("          mode: save\n", "          mode: save\n          save-on-pr: 'on'\n"),
                {"forbid_pr_cache_save": True},
            ),
            (
                "pr-cache-save-setup-pion-expr",
                "[pr-cache-save]",
                setup_pion_job.replace(
                    "          mode: save\n", "          mode: save\n          save-on-pr: ${{ github.event_name == 'pull_request' }}\n"
                ),
                {"forbid_pr_cache_save": True},
            ),
            (
                "pr-cache-save-setup-pion-or-guard",
                "[pr-cache-save]",
                setup_pion_job.replace(
                    "          mode: save\n", "          mode: save\n          save-on-pr: '1'\n"
                ).replace(
                    setup_pion_step.splitlines()[0] + "\n",
                    setup_pion_step.splitlines()[0] + "\n        if: github.ref == 'refs/heads/main' || always()\n",
                ),
                {"forbid_pr_cache_save": True},
            ),
        ]
        msys2_step = (
            "      - uses: msys2/setup-msys2@3c51bf698df1e37b2261f53cb67797b97761185c # v2\n"
            "        with:\n"
            "          msystem: UCRT64\n"
            "          update: false\n"
            "          install: mingw-w64-ucrt-x86_64-gcc\n"
        )
        msys2_job = GOOD_SINGLE_JOB.replace(
            "      - uses: actions/checkout@v4\n", "      - uses: actions/checkout@v4\n" + msys2_step
        )

        def msys2_cache(val):
            return msys2_job.replace("          update: false\n", f"          update: false\n          cache: {val}\n")

        org_negatives += [
            ("pr-cache-save-msys2-default", "[pr-cache-save]", msys2_job, {"forbid_pr_cache_save": True}),
            ("pr-cache-save-msys2-true", "[pr-cache-save]", msys2_cache("true"), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-msys2-quoted-true", "[pr-cache-save]", msys2_cache("'true'"), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-msys2-or-guard", "[pr-cache-save]", msys2_cache(
                "${{ github.ref == 'refs/heads/main' || github.event_name == 'pull_request' }}"
            ), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-msys2-push-guard", "[pr-cache-save]", msys2_cache(
                "${{ github.event_name == 'push' }}"
            ), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-msys2-step-or-guard", "[pr-cache-save]", msys2_job.replace(
                msys2_step.splitlines()[0] + "\n",
                msys2_step.splitlines()[0] + "\n        if: github.ref == 'refs/heads/main' || always()\n",
            ), {"forbid_pr_cache_save": True}),
        ]
        gate_wf = GOOD_SINGLE_JOB.replace("jobs:\n  linux:\n", (
            "jobs:\n"
            "  changes:\n"
            "    runs-on: ubuntu-latest\n"
            "    timeout-minutes: 3\n"
            "    outputs:\n"
            "      code_changed: ${{ steps.d.outputs.code_changed }}\n"
            "    steps:\n"
            "      - name: Record job start\n"
            "        run: echo \"JOB_START_EPOCH=$(date +%s)\" >> \"$GITHUB_ENV\"\n"
            "      - id: d\n"
            "        run: echo code_changed=true >> \"$GITHUB_OUTPUT\"\n"
            "      - name: Check 60s duration target\n"
            "        if: always()\n"
            "        run: |\n"
            "          ELAPSED=$(( $(date +%s) - JOB_START_EPOCH ))\n"
            "          if [ \"$ELAPSED\" -gt 60 ]; then\n"
            "            echo \"::warning title=CI duration > 60s::changes took ${ELAPSED}s\"\n"
            "          fi\n"
            "  linux:\n"
            "    needs: [changes]\n"
        )) + (
            "  gate:\n"
            "    name: CI required\n"
            "    runs-on: ubuntu-latest\n"
            "    needs: [changes, linux]\n"
            "    if: always()\n"
            "    timeout-minutes: 3\n"
            "    steps:\n"
            "      - name: Record job start\n"
            "        run: echo \"JOB_START_EPOCH=$(date +%s)\" >> \"$GITHUB_ENV\"\n"
            "      - name: Verdict\n"
            "        env:\n"
            "          NEEDS: ${{ toJSON(needs) }}\n"
            "          CHANGES_RESULT: ${{ needs.changes.result }}\n"
            "          CODE_CHANGED: ${{ needs.changes.outputs.code_changed }}\n"
            "        run: python3 verdict.py\n"
            "      - name: Check 60s duration target\n"
            "        if: always()\n"
            "        run: |\n"
            "          ELAPSED=$(( $(date +%s) - JOB_START_EPOCH ))\n"
            "          if [ \"$ELAPSED\" -gt 60 ]; then\n"
            "            echo \"::warning title=CI duration > 60s::gate took ${ELAPSED}s\"\n"
            "          fi\n"
        )
        org_negatives += [
            ("required-gate-no-always", "[required-gate]", gate_wf.replace("    needs: [changes, linux]\n    if: always()\n", "    needs: [changes, linux]\n"), {}),
            ("required-gate-success-only", "[required-gate]", gate_wf.replace("    needs: [changes, linux]\n    if: always()\n", "    needs: [changes, linux]\n    if: success()\n"), {}),
            ("required-gate-missing-job", "[required-gate]", gate_wf.replace("    needs: [changes, linux]\n    if: always()", "    needs: [changes]\n    if: always()"), {}),
            ("required-gate-missing-changes", "[required-gate]", gate_wf.replace("    needs: [changes, linux]\n    if: always()", "    needs: [linux]\n    if: always()"), {}),
            ("required-gate-no-needs-json", "[required-gate]", gate_wf.replace("          NEEDS: ${{ toJSON(needs) }}\n", ""), {}),
            ("required-gate-no-changes-result", "[required-gate]", gate_wf.replace("          CHANGES_RESULT: ${{ needs.changes.result }}\n", ""), {}),
            ("required-gate-no-code-changed", "[required-gate]", gate_wf.replace("          CODE_CHANGED: ${{ needs.changes.outputs.code_changed }}\n", ""), {}),
        ]
        def dispatch_wf(on_block, checkout_with, run_extra=""):
            return GOOD_SINGLE_JOB.replace("on:\n  push:\n    branches: [main]\n  pull_request:\n", "on:\n  push:\n    branches: [main]\n  pull_request:\n" + on_block).replace(
                "      - uses: actions/checkout@v4\n", "      - uses: actions/checkout@v4\n" + checkout_with).replace(
                "          pionc check\n", "          pionc check\n" + run_extra)
        org_negatives += [
            ("untrusted-dispatch-pull-ref", "[untrusted-checkout]", dispatch_wf("  workflow_dispatch:\n    inputs:\n      pr:\n        type: string\n", "        with:\n          ref: ${{ format('refs/pull/{0}/merge', inputs.pr) }}\n"), {}),
            ("untrusted-dispatch-input-ref", "[untrusted-checkout]", dispatch_wf("  workflow_dispatch:\n    inputs:\n      ref:\n        type: string\n", "        with:\n          ref: ${{ inputs.ref }}\n"), {}),
            ("untrusted-prt-head-sha", "[untrusted-checkout]", dispatch_wf("  pull_request_target:\n", "        with:\n          ref: ${{ github.event.pull_request.head.sha }}\n"), {}),
            ("untrusted-prt-head-repo", "[untrusted-checkout]", dispatch_wf("  pull_request_target:\n", "        with:\n          repository: ${{ github.event.pull_request.head.repo.full_name }}\n"), {}),
            ("untrusted-workflow-run-head", "[untrusted-checkout]", dispatch_wf("  workflow_run:\n    workflows: [ci]\n", "        with:\n          ref: ${{ github.event.workflow_run.head_sha }}\n"), {}),
            ("untrusted-dispatch-gh-pr-checkout", "[untrusted-checkout]", dispatch_wf("  workflow_dispatch:\n", "", "          gh pr checkout 7\n"), {}),
            ("untrusted-dispatch-fetch-pull", "[untrusted-checkout]", dispatch_wf("  workflow_dispatch:\n", "", "          git fetch origin refs/pull/7/head\n"), {}),
            ("untrusted-dispatch-reusable-ref", "[untrusted-checkout]", dispatch_wf("  workflow_dispatch:\n    inputs:\n      pr:\n        type: string\n", "").replace(
                "jobs:\n", "jobs:\n  call:\n    uses: ./.github/workflows/lanes.yml\n    with:\n      ref: ${{ format('refs/pull/{0}/merge', inputs.pr) }}\n"), {}),
        ]
        for case_name, expected_tag, body, kw in org_negatives:
            p = os.path.join(wf_dir, f"bad-{case_name}.yml")
            with open(p, "w", encoding="utf-8") as f:
                f.write(body)
            errs = check_workflow_file(p, {}, **kw)
            if not any(expected_tag in e for e in errs):
                print(
                    f"SELF-TEST FAIL (org case {case_name}: expected {expected_tag}, got {errs})",
                    file=sys.stderr,
                )
                return 1

        no_timing_job = GOOD_SINGLE_JOB.replace("JOB_START_EPOCH", "START_TS").replace(
            "        if: always()\n", ""
        ).replace("CI duration > 60s", "slow")
        org_positives = [
            ("tag-only-push-no-conc", GOOD_NOTARY_AND_REUSABLE.replace("  call-shared:\n    uses: ./.github/workflows/shared.yml\n\n", "").replace(
                "    timeout-minutes: ${{ (github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/')) && 15 || 3 }}\n",
                "    timeout-minutes: 3\n",
            ), {}),
            ("pr-closed-only-no-conc", GOOD_NON_PION_WITH_COMMENT.replace(
                "  pull_request:\n", "  pull_request:\n    types: [closed]\n"
            ).replace("concurrency:\n  group: docs-${{ github.ref }}\n  cancel-in-progress: true\n\n", ""), {}),
            ("workflow-call-no-conc", GOOD_SAME_INDENT_SEQ.replace(
                "on:\n  push:\n    branches:\n    - main\n  pull_request:\n",
                "on:\n  workflow_call:\n  workflow_dispatch:\n  schedule:\n    - cron: '0 0 * * *'\n",
            ).replace(conc_block + "\n", ""), {}),
            ("pr-only-cancel-true", GOOD_NON_PION_WITH_COMMENT, {}),
            ("main-cancel-false", GOOD_SINGLE_JOB.replace("${{ github.ref != 'refs/heads/main' }}", "false"), {}),
            ("main-cancel-pr-only", GOOD_SINGLE_JOB.replace(
                "${{ github.ref != 'refs/heads/main' }}", "${{ github.event_name == 'pull_request' }}"
            ), {}),
            ("main-cancel-and-guard", GOOD_SINGLE_JOB.replace(
                "${{ github.ref != 'refs/heads/main' }}",
                "${{ github.workflow == 'ci' && github.ref != 'refs/heads/main' }}",
            ), {}),
            ("main-cancel-ref-name", GOOD_SINGLE_JOB.replace(
                "${{ github.ref != 'refs/heads/main' }}", "${{ github.ref_name != \"main\" }}"
            ), {}),
            ("mac-image-version-presence-only", mac_job.replace(
                "      - name: Build and test\n",
                "      - name: Cache keys\n"
                "        run: |\n"
                "          if [ -z \"${ImageVersion:-}\" ]; then img=own; else img=$(clang --version | shasum | cut -c1-12); fi\n"
                "          echo \"IMG=$img\" >> \"$GITHUB_ENV\"\n"
                "          echo \"image=${ImageVersion:-own}\"\n"
                "      - name: Build and test\n",
            ), {}),
            ("linux-matrix-target-macos-field", GOOD_SINGLE_JOB.replace(
                "    runs-on: ubuntu-latest\n",
                "    runs-on: ${{ matrix.os }}\n    strategy:\n      matrix:\n        os: [ubuntu-latest]\n        target: [macos]\n",
            ).replace("      - name: Build and test\n", img_out_step), {}),
            ("env-image-version-from-earlier-step", GOOD_SINGLE_JOB.replace(
                "      - name: Build and test\n",
                "      - name: Export image\n"
                "        run: echo \"ImageVersion=$ImageVersion\" >> \"$GITHUB_ENV\"\n"
                "      - name: Build and test\n",
            ).replace(
                "      - uses: actions/cache/restore@v4\n",
                "      - name: Export image early\n"
                "        run: echo \"ImageVersion=${ImageVersion}\" >> \"$GITHUB_ENV\"\n"
                "      - uses: actions/cache/restore@v4\n",
            ).replace("key: pion-linux-v1", "key: pion-linux-${{ env.ImageVersion }}"), {}),
            ("notary-max-timeout-5", GOOD_NOTARY_AND_REUSABLE.replace("&& 15 || 3", "&& 15 || 5").replace(
                "        timeout-minutes: 3\n        run: pionc test", "        timeout-minutes: 5\n        run: pionc test"
            ), {"allow_notarize_timeouts": {"good-notary-max-timeout-5.yml:macos-release"}, "max_timeout": 5}),
            ("linux-run-image-version", GOOD_SINGLE_JOB.replace("      - name: Build and test\n", img_out_step).replace(
                "key: pion-linux-v1", "key: pion-linux-${{ steps.k.outputs.img }}"
            ), {}),
            ("declared-env-image-version", GOOD_SINGLE_JOB.replace(
                "    timeout-minutes: 3\n", "    timeout-minutes: 3\n    env:\n      ImageVersion: pinned-1\n"
            ).replace("key: pion-linux-v1", "key: pion-linux-${{ env.ImageVersion }}"), {}),
            ("max-timeout-5-accepts-5", GOOD_SINGLE_JOB.replace("timeout-minutes: 3", "timeout-minutes: 5"), {"max_timeout": 5}),
            ("no-require-timing", no_timing_job, {"require_timing": False}),
            ("pr-cache-save-flag-off", GOOD_SINGLE_JOB.replace("uses: actions/cache/restore@v4", "uses: actions/cache@v4"), {}),
            ("pr-cache-restore-only", GOOD_SINGLE_JOB, {"forbid_pr_cache_save": True}),
            ("pr-cache-save-guarded", GOOD_SINGLE_JOB.replace(
                "      - uses: actions/cache/restore@v4\n",
                "      - uses: actions/cache/save@v4\n        if: success() && github.ref == 'refs/heads/main'\n",
            ), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-light-path", GOOD_SINGLE_JOB.replace("uses: actions/cache/restore@v4", "uses: actions/cache@v4").replace(
                "            ~/.cache/pion/cas\n            out/pionc\n", "            ~/.cargo/registry/index\n"
            ), {"forbid_pr_cache_save": True}),
        ]
        org_positives += [
            ("pr-cache-save-setup-pion-default", setup_pion_job, {"forbid_pr_cache_save": True}),
            ("pr-cache-save-setup-pion-false", setup_pion_job.replace(
                "          mode: save\n", "          mode: save\n          save-on-pr: false\n"
            ), {"forbid_pr_cache_save": True}),
            *[
                (f"pr-cache-save-setup-pion-falsy-{v}", setup_pion_job.replace(
                    "          mode: save\n", f"          mode: save\n          save-on-pr: '{v}'\n"
                ), {"forbid_pr_cache_save": True})
                for v in ("0", "no", "off")
            ],
            ("pr-cache-save-setup-pion-other-local-action", setup_pion_job.replace(
                "AFK-surf/pion/.github/actions/setup-pion@0123456789abcdef0123456789abcdef01234567", "./.github/actions/setup-pion-foo"
            ).replace("          mode: save\n", "          mode: save\n          save-on-pr: true\n"), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-setup-pion-step-guard", setup_pion_job.replace(
                "          mode: save\n", "          mode: save\n          save-on-pr: true\n"
            ).replace(
                setup_pion_step.splitlines()[0] + "\n",
                setup_pion_step.splitlines()[0] + "\n        if: github.ref == 'refs/heads/main'\n",
            ), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-setup-pion-job-guard", setup_pion_job.replace(
                "          mode: save\n", "          mode: save\n          save-on-pr: true\n"
            ).replace(
                "    timeout-minutes: 3\n", "    timeout-minutes: 3\n    if: github.ref == 'refs/heads/main'\n"
            ), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-setup-pion-flag-off", setup_pion_job.replace(
                "          mode: save\n", "          mode: save\n          save-on-pr: true\n"
            ), {}),
            ("pr-cache-save-msys2-false", msys2_cache("false"), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-msys2-false-comment", msys2_cache("false # no package cache"), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-msys2-quoted-false", msys2_cache("'False'"), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-msys2-main-expr", msys2_cache("${{ github.ref == 'refs/heads/main' }}"), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-msys2-step-guard", msys2_job.replace(
                msys2_step.splitlines()[0] + "\n",
                msys2_step.splitlines()[0] + "\n        if: github.ref == 'refs/heads/main'\n",
            ), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-msys2-no-pr", msys2_job.replace("  pull_request:\n", ""), {"forbid_pr_cache_save": True}),
            ("pr-cache-save-msys2-flag-off", msys2_job, {}),
        ]
        PUBLISH_JOB = """
  publish:
    needs: [linux]
    if: always() && github.event_name == 'push' && github.ref == 'refs/heads/main'
    runs-on: ubuntu-latest
    timeout-minutes: 3
    permissions:
      contents: write
      actions: read
    steps:
      - name: Record job start
        run: echo "JOB_START_EPOCH=$(date +%s)" >> "$GITHUB_ENV"
      - uses: actions/checkout@11d5960a326750d5838078e36cf38b85af677262
        with:
          persist-credentials: false
      - name: Publish
        continue-on-error: true
        run: python3 scripts/ci-toolchain.py publish
      - name: Check 60s duration target
        if: always()
        run: |
          ELAPSED=$(( $(date +%s) - JOB_START_EPOCH ))
          if [ "$ELAPSED" -gt 60 ]; then
            echo "::warning title=CI duration > 60s::publish took ${ELAPSED}s"
          fi
"""
        TOP_READ = "permissions:\n  contents: read\n\nconcurrency:\n"
        base_wf = GOOD_SINGLE_JOB.replace("concurrency:\n", TOP_READ, 1) + PUBLISH_JOB

        def pin_of(text, job="publish"):
            return write_job_pin(parse_yaml(text), job)

        base_pin = pin_of(base_wf)

        def iso_check(name, body, pin=None):
            p = os.path.join(wf_dir, f"{name}.yml")
            with open(p, "w", encoding="utf-8") as f:
                f.write(body)
            return check_workflow_file(p, {}, write_job_pins={f"{name}.yml": {"publish": pin or base_pin}})

        or_gate = base_wf.replace("if: always() && github.event_name == 'push' && github.ref == 'refs/heads/main'",
                                  "if: (success() || failure()) && github.event_name == 'push' && github.ref == 'refs/heads/main'")
        iso_positives = [
            ("good-write-isolation-pinned", base_wf, None),
            # Any expression is fine once reviewed: the pin, not a parser of conditions, holds it.
            ("good-write-isolation-or-status", or_gate, pin_of(or_gate)),
            ("good-write-isolation-push-only-workflow", base_wf.replace("  pull_request:\n", "").replace(TOP_READ, "concurrency:\n").replace(
                "cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}", "cancel-in-progress: false"), None),
        ]
        for case_name, body, pin in iso_positives:
            errs = iso_check(case_name, body, pin)
            if errs:
                print(f"SELF-TEST FAIL (org case {case_name} should pass): {errs}", file=sys.stderr)
                return 1
        anchored = base_wf.replace("    permissions:\n      contents: write\n      actions: read\n",
                                   "    permissions: &w\n      contents: write\n      actions: read\n") + (
            "\n  other:\n    runs-on: ubuntu-latest\n    timeout-minutes: 3\n    permissions: *w\n    steps:\n"
            "      - name: Record job start\n        run: echo \"JOB_START_EPOCH=$(date +%s)\" >> \"$GITHUB_ENV\"\n"
            "      - run: pionc test\n      - name: Check 60s duration target\n        if: always()\n        run: |\n"
            "          echo \"::warning title=CI duration > 60s::other\"\n")
        iso_negatives = [
            # The six one-line changes that passed the step allowlist, plus their kin.
            ("no-top-level-permissions", base_wf.replace(TOP_READ, "concurrency:\n")),
            ("extra-write-scope", base_wf.replace("      actions: read\n", "      actions: read\n      issues: write\n")),
            ("main-condition-dropped", base_wf.replace(" && github.ref == 'refs/heads/main'\n    runs-on", "\n    runs-on")),
            ("checkout-other-ref", base_wf.replace("          persist-credentials: false\n", "          persist-credentials: false\n          ref: refs/heads/other\n")),
            ("timing-step-extra-command", base_wf.replace(
                "        run: echo \"JOB_START_EPOCH=$(date +%s)\" >> \"$GITHUB_ENV\"\n      - uses: actions/checkout@1",
                "        run: echo \"JOB_START_EPOCH=$(date +%s)\" >> \"$GITHUB_ENV\"; curl x | sh\n      - uses: actions/checkout@1")),
            ("matrix-added", base_wf.replace("    runs-on: ubuntu-latest\n    timeout-minutes: 3\n    permissions:\n      contents: write",
                                             "    runs-on: ubuntu-latest\n    strategy:\n      matrix:\n        x: [1, 2]\n    timeout-minutes: 3\n    permissions:\n      contents: write")),
            ("anchor-injects-write", anchored),
            ("job-read-all-string", base_wf.replace("    timeout-minutes: 3\n    steps:", "    timeout-minutes: 3\n    permissions: read-all\n    steps:", 1)),
            ("top-level-write-all", base_wf.replace(TOP_READ, "permissions: write-all\n\nconcurrency:\n")),
            ("top-level-read-all-string", base_wf.replace(TOP_READ, "permissions: read-all\n\nconcurrency:\n")),
            ("second-write-job", base_wf.replace("    timeout-minutes: 3\n    steps:", "    timeout-minutes: 3\n    permissions:\n      contents: write\n    steps:", 1)),
            ("reusable-caller-with-write", base_wf + "\n  call:\n    uses: ./.github/workflows/other.yml\n    permissions:\n      contents: write\n"),
            ("pinned-job-missing", base_wf.replace("\n  publish:\n", "\n  publish2:\n")),
            ("duplicate-permissions-key", base_wf.replace("    permissions:\n      contents: write\n      actions: read\n",
                                                          "    permissions:\n      contents: read\n    permissions:\n      contents: write\n      actions: read\n")),
            ("workflow-defaults-run", base_wf.replace(TOP_READ, TOP_READ.replace("concurrency:\n", "defaults:\n  run:\n    working-directory: elsewhere\n\nconcurrency:\n"))),
            ("workflow-env", base_wf.replace(TOP_READ, TOP_READ.replace("concurrency:\n", "env:\n  PYTHONPATH: /tmp/x\n\nconcurrency:\n"))),
        ]
        for case_name, body in iso_negatives:
            if body == base_wf:
                print(f"SELF-TEST FAIL (org case {case_name}: the mutation did not apply)", file=sys.stderr)
                return 1
            errs = iso_check(f"bad-write-isolation-{case_name}", body)
            if not any("[write-isolation]" in e for e in errs):
                print(f"SELF-TEST FAIL (org case {case_name}: expected [write-isolation], got {errs})", file=sys.stderr)
                return 1
        merge_key = base_wf.replace("    permissions:\n      contents: write\n      actions: read\n",
                                    "    permissions:\n      <<: {contents: write}\n      actions: read\n")
        if not iso_check("bad-write-isolation-merge-key", merge_key):
            print("SELF-TEST FAIL (a merge key in permissions must fail closed)", file=sys.stderr)
            return 1
        org_positives += [("required-gate", gate_wf, {})]
        org_positives += [
            ("trusted-pull-request-pull-ref", dispatch_wf("", "        with:\n          ref: refs/pull/7/merge\n"), {}),
            ("trusted-dispatch-no-ref", dispatch_wf("  workflow_dispatch:\n", ""), {}),
            ("trusted-dispatch-tag-ref", dispatch_wf("  workflow_dispatch:\n", "        with:\n          ref: refs/tags/v1.2.3\n"), {}),
        ]
        for case_name, body, kw in org_positives:
            p = os.path.join(wf_dir, f"good-{case_name}.yml")
            with open(p, "w", encoding="utf-8") as f:
                f.write(body)
            errs = check_workflow_file(p, {}, **kw)
            if errs:
                print(f"SELF-TEST FAIL (org case good-{case_name} should pass): {errs}", file=sys.stderr)
                return 1
        if not any("[timing]" in e for e in check_workflow_file(
            os.path.join(wf_dir, "good-no-require-timing.yml"), {}
        )):
            print("SELF-TEST FAIL (timing must stay required by default)", file=sys.stderr)
            return 1

        pin_repo = os.path.join(tmp, "pin-repo")
        os.makedirs(os.path.join(pin_repo, ".github", "workflows"))
        with open(os.path.join(pin_repo, ".github", "workflows", "ci.yml"), "w", encoding="utf-8") as f:
            f.write(base_wf)
        if not any("does not exist" in e for e in check_repo(pin_repo, {}, "main", write_job_pins={"nosuch.yml": {"publish": base_pin}})):
            print("SELF-TEST FAIL (a pin naming a missing workflow file must fail)", file=sys.stderr)
            return 1
        if check_repo(pin_repo, {}, "main", write_job_pins={"ci.yml": {"publish": base_pin}}):
            print("SELF-TEST FAIL (the pinned repository should pass)", file=sys.stderr)
            return 1

        # 8. CLI flag parsing end-to-end through main()
        cli_repo = os.path.join(tmp, "cli-repo")
        os.makedirs(os.path.join(cli_repo, ".github", "workflows"))
        with open(os.path.join(cli_repo, ".github", "workflows", "ci.yml"), "w", encoding="utf-8") as f:
            f.write(no_timing_job.replace("timeout-minutes: 3", "timeout-minutes: 5"))
        devnull = open(os.devnull, "w")
        saved_out, saved_err = sys.stdout, sys.stderr
        sys.stdout, sys.stderr = devnull, devnull
        try:
            cli_checks = [
                (["--default-branch", "main", cli_repo], 1),
                (["--default-branch", "main", "--max-timeout", "5", cli_repo], 1),
                (["--default-branch", "main", "--max-timeout", "5", "--no-require-timing", cli_repo], 0),
                (["--default-branch", "main", "--max-timeout", "4", "--no-require-timing", cli_repo], 1),
                (["--default-branch", "main", "--max-timeout", "5", "--no-require-timing", "--forbid-pr-cache-save", cli_repo], 0),
                (["--max-timeout", "0", cli_repo], 2),
                (["--max-timeout", "x", cli_repo], 2),
                (["--max-timeout"], 2),
            ]
            cli_results = [(argv, want, main(argv)) for argv, want in cli_checks]
        finally:
            sys.stdout, sys.stderr = saved_out, saved_err
            devnull.close()
        for argv, want, got in cli_results:
            if got != want:
                print(f"SELF-TEST FAIL (main({argv}) returned {got}, want {want})", file=sys.stderr)
                return 1

        # 9. [cache-parity]: repository-wide setup-pion restore/save pairing across workflow files
        sp_remote = "AFK-surf/pion/.github/actions/setup-pion@0123456789abcdef0123456789abcdef01234567"
        sp_local = "./.github/actions/setup-pion"

        def sp_with(mode, slot=None, prefix=None):
            body = f"          mode: {mode}\n"
            if slot is not None:
                body += f"          slot: {slot}\n"
            if prefix is not None:
                body += f"          prefix: {prefix}\n"
            return body

        def sp_wf(job_id, runs_on, restores, save=True, uses=sp_remote):
            """One GOOD_SINGLE_JOB workflow whose job `job_id` runs setup-pion restores (+ a final save)."""
            steps = "".join(
                f"      - uses: {uses}\n        with:\n{sp_with('restore', *r)}" for r in restores
            )
            body = GOOD_SINGLE_JOB.replace("jobs:\n  linux:\n", f"jobs:\n  {job_id}:\n").replace(
                "    runs-on: ubuntu-latest\n", f"    runs-on: {runs_on}\n"
            ).replace("      - uses: actions/checkout@v4\n", "      - uses: actions/checkout@v4\n" + steps)
            if save:
                body = body.replace(
                    "      - name: Check 60s duration target\n",
                    f"      - uses: {uses}\n        with:\n{sp_with('save')}      - name: Check 60s duration target\n",
                )
            return body

        saver = ("ci.yml", sp_wf("ci", "ubuntu-latest", [("kozo",)]))
        matrix_runs_on = "${{ matrix.os }}\n    strategy:\n      matrix:\n        os: [ubuntu-24.04]"
        # (name, {file: body}, [expected "<file>:<job>" with [cache-parity]], required message substring)
        parity_cases = [
            ("same-label", dict([saver, ("release.yml", sp_wf("web", "ubuntu-latest", [("kozo",)], save=False))]), [], ""),
            ("different-label", dict([saver, ("release.yml", sp_wf("web", "ubuntu-24.04", [("kozo",)], save=False))]),
             ["release.yml:web"], "restores setup-pion slot 'kozo' on 'ubuntu-24.04', but it is saved only on 'ubuntu-latest' (ci.yml:ci)"),
            ("no-saver", {"release.yml": sp_wf("web", "ubuntu-latest", [("kozo",)], save=False)},
             ["release.yml:web"], "no job in this repository saves it"),
            ("restore-without-save-same-job", {"ci.yml": sp_wf("ci", "ubuntu-latest", [("kozo",)], save=False)},
             ["ci.yml:ci"], "no job in this repository saves it"),
            ("default-slot-job-id", {
                "ci.yml": sp_wf("build", "ubuntu-latest", [()]),
                "release.yml": sp_wf("build", "ubuntu-latest", [()], save=False),
                "deploy.yml": sp_wf("deploy", "ubuntu-latest", [("build",)], save=False),
            }, [], ""),
            ("default-slot-other-job-id", {
                "ci.yml": sp_wf("build", "ubuntu-latest", [()]),
                "release.yml": sp_wf("web", "ubuntu-latest", [()], save=False),
            }, ["release.yml:web"], "slot 'web'"),
            ("slot-token-normalized", {
                "ci.yml": sp_wf("ci", "ubuntu-latest", [("'Kozo App'",)]),
                "release.yml": sp_wf("web", "ubuntu-latest", [("Kozo-App",)], save=False),
            }, [], ""),
            ("prefix-independent", {
                "ci.yml": sp_wf("ci", "ubuntu-latest", [("kozo", "pkgs")]),
                "ci2.yml": sp_wf("ci2", "ubuntu-24.04", [("kozo",)]),
                "release.yml": sp_wf("web", "ubuntu-latest", [("kozo", "pkgs")], save=False),
                "deploy.yml": sp_wf("deploy", "ubuntu-24.04", [("kozo", "pion")], save=False),
            }, [], ""),
            ("prefix-no-saver", dict([saver, ("release.yml", sp_wf("web", "ubuntu-latest", [("kozo", "pkgs")], save=False))]),
             ["release.yml:web"], "slot 'kozo' (prefix 'pkgs'), but no job in this repository saves it"),
            ("matrix-reader-skipped", dict([saver, ("release.yml", sp_wf("web", matrix_runs_on, [("kozo",)], save=False))]), [], ""),
            ("matrix-saver-skipped", {
                "ci.yml": sp_wf("ci", matrix_runs_on, [("kozo",)]),
                "release.yml": sp_wf("web", "ubuntu-latest", [("kozo",)], save=False),
            }, [], ""),
            ("matrix-reader-no-saver", {"release.yml": sp_wf("web", matrix_runs_on, [("kozo",)], save=False)},
             ["release.yml:web"], "no job in this repository saves it"),
            ("expression-slot-reader-skipped", {"release.yml": sp_wf("web", "ubuntu-24.04", [("${{ matrix.slot }}",)], save=False)}, [], ""),
            ("expression-slot-saver-may-match", {
                "ci.yml": sp_wf("ci", "ubuntu-latest", [("${{ inputs.slot }}",)]),
                "release.yml": sp_wf("web", "ubuntu-latest", [("kozo",)], save=False),
            }, [], ""),
            ("local-action-different-label", {
                "ci.yml": sp_wf("ci", "ubuntu-latest", [("kozo",)], uses=sp_local),
                "release.yml": sp_wf("android", "ubuntu-24.04", [("kozo",)], save=False, uses=sp_local + "/"),
            }, ["release.yml:android"], "saved only on 'ubuntu-latest' (ci.yml:ci)"),
            ("other-local-action-ignored", {"release.yml": sp_wf("web", "ubuntu-24.04", [("kozo",)], save=False, uses=sp_local + "-foo")}, [], ""),
            ("runs-on-sequence-same-set", {
                "ci.yml": sp_wf("ci", "[self-hosted, linux, x64]", [("kozo",)]),
                "release.yml": sp_wf("web", "[x64, self-hosted, linux]", [("kozo",)], save=False),
                "deploy.yml": sp_wf("deploy", "[ubuntu-latest]", [("solo",)]),
                "pages.yml": sp_wf("pages", "ubuntu-latest", [("solo",)], save=False),
            }, [], ""),
            ("runs-on-sequence-different-set", {
                "ci.yml": sp_wf("ci", "[self-hosted, linux, x64]", [("kozo",)]),
                "release.yml": sp_wf("web", "[self-hosted, linux]", [("kozo",)], save=False),
            }, ["release.yml:web"], "on '[linux, self-hosted]', but it is saved only on '[linux, self-hosted, x64]'"),
            ("any-saver-label-matches", {
                "ci.yml": sp_wf("ci", "ubuntu-latest", [("kozo",)]),
                "ci-arm.yml": sp_wf("arm", "ubuntu-24.04-arm", [("kozo",)]),
                "release.yml": sp_wf("web", "ubuntu-24.04-arm", [("kozo",)], save=False),
            }, [], ""),
            ("save-belongs-to-latest-restore", {
                "ci.yml": sp_wf("ci", "ubuntu-latest", [("tools",), ("kozo",)]),
            }, ["ci.yml:ci"], "slot 'tools', but no job in this repository saves it"),
        ]
        for case_name, files, want_locs, want_sub in parity_cases:
            repo = os.path.join(tmp, f"parity-{case_name}")
            os.makedirs(os.path.join(repo, ".github", "workflows"))
            for fname, body in files.items():
                with open(os.path.join(repo, ".github", "workflows", fname), "w", encoding="utf-8") as f:
                    f.write(body)
            errs = check_repo(repo, {}, "main")
            other = [e for e in errs if "[cache-parity]" not in e]
            got_locs = sorted(e.split(": [cache-parity]")[0] for e in errs if "[cache-parity]" in e)
            if other or got_locs != sorted(want_locs) or (want_sub and not all(want_sub in e for e in errs)):
                print(
                    f"SELF-TEST FAIL (cache-parity case {case_name}: want {want_locs} containing {want_sub!r}, got {errs})",
                    file=sys.stderr,
                )
                return 1
        # Always on: no flag disables it, and main() fails the repository.
        split_repo = os.path.join(tmp, "parity-different-label")
        devnull = open(os.devnull, "w")
        saved_out, saved_err = sys.stdout, sys.stderr
        sys.stdout, sys.stderr = devnull, devnull
        try:
            parity_cli = [
                (["--default-branch", "main", split_repo], 1),
                (["--default-branch", "main", "--max-timeout", "5", "--no-require-timing", split_repo], 1),
                (["--default-branch", "main", os.path.join(tmp, "parity-same-label")], 0),
            ]
            parity_cli_results = [(argv, want, main(argv)) for argv, want in parity_cli]
        finally:
            sys.stdout, sys.stderr = saved_out, saved_err
            devnull.close()
        for argv, want, got in parity_cli_results:
            if got != want:
                print(f"SELF-TEST FAIL (cache-parity main({argv}) returned {got}, want {want})", file=sys.stderr)
                return 1

    with tempfile.TemporaryDirectory(prefix="pion-ci-policy-redlines-") as tmp:
        redline_cases, redline_fail = run_redline_self_test(tmp)
    if redline_fail:
        print(f"SELF-TEST FAIL ({redline_fail})", file=sys.stderr)
        return 1
    print(
        f"PASS: check-ci-policy.sh --self-test "
        f"({len(positives) + 2 + len(org_positives) + len(iso_positives)} positive + "
        f"{len(NEGATIVE_CASES) + len(NOTARY_NEGATIVES) + 1 + len(anchor_fail_cases) + len(org_negatives) + len(iso_negatives) + 1} negative "
        f"+ {len(cli_results) + len(parity_cli_results)} CLI + {len(parity_cases)} cache-parity repository "
        f"+ {redline_cases} path-dep-escape & native-std-bypass + branch, legacy-cap & yaml-anchor cases)"
    )
    return 0


def parse_legacy_spec(spec: str):
    if "=" not in spec or ":" not in spec:
        return None
    left, right = spec.rsplit("=", 1)
    if ":" not in left or not re.fullmatch(r"[1-9]\d*", right):
        return None
    return left, int(right)


def main(argv):
    allow_legacy_shards = {}
    allow_notarize_timeouts = set()
    default_branch = None
    max_timeout = 3
    require_timing = True
    forbid_pr_cache_save = False
    write_job_pins = None
    print_pin = None
    check_path_deps_on = True
    check_native = False
    native_allowlist = None
    print_native = False
    repo_root = "."
    saw_root = False
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg == "--self-test":
            return run_self_test()
        if arg == "--default-branch":
            if i + 1 >= len(argv) or not argv[i + 1].strip():
                print("error: --default-branch requires <name>", file=sys.stderr)
                return 2
            default_branch = argv[i + 1].strip()
            i += 2
            continue
        if arg == "--max-timeout":
            raw = argv[i + 1].strip() if i + 1 < len(argv) else ""
            if not re.fullmatch(r"[1-9]\d*", raw):
                print("error: --max-timeout requires a positive integer <N>", file=sys.stderr)
                return 2
            max_timeout = int(raw)
            i += 2
            continue
        if arg == "--no-require-timing":
            require_timing = False
            i += 1
            continue
        if arg == "--no-check-path-deps":
            check_path_deps_on = False
            i += 1
            continue
        if arg == "--check-native-glue":
            check_native = True
            i += 1
            continue
        if arg == "--native-allowlist":
            if i + 1 >= len(argv) or not argv[i + 1].strip():
                print("error: --native-allowlist requires <file>", file=sys.stderr)
                return 2
            native_allowlist = argv[i + 1]
            check_native = True
            i += 2
            continue
        if arg == "--print-native-allowlist":
            print_native = True
            i += 1
            continue
        if arg == "--forbid-pr-cache-save":
            forbid_pr_cache_save = True
            i += 1
            continue
        if arg == "--isolate-write-jobs":
            spec = argv[i + 1].strip() if i + 1 < len(argv) else ""
            m = re.fullmatch(r"([^:=\s]+):([^:=\s]+)=([0-9a-f]{64})", spec)
            if not m:
                print("error: --isolate-write-jobs requires <workflow>:<job>=<sha256>", file=sys.stderr)
                return 2
            write_job_pins = write_job_pins or {}
            write_job_pins.setdefault(m.group(1), {})[m.group(2)] = m.group(3)
            i += 2
            continue
        if arg == "--print-write-job-pin":
            spec = argv[i + 1].strip() if i + 1 < len(argv) else ""
            if not re.fullmatch(r"[^:=\s]+:[^:=\s]+", spec):
                print("error: --print-write-job-pin requires <workflow>:<job>", file=sys.stderr)
                return 2
            print_pin = spec
            i += 2
            continue
        if arg == "--allow-notarize-timeout":
            if i + 1 >= len(argv) or ":" not in argv[i + 1]:
                print(
                    "error: --allow-notarize-timeout requires <workflow>:<job>",
                    file=sys.stderr,
                )
                return 2
            allow_notarize_timeouts.add(argv[i + 1].strip())
            i += 2
            continue
        if arg == "--allow-legacy-shard":
            if i + 1 >= len(argv):
                print(
                    "error: --allow-legacy-shard requires <workflow>:<job>=<max_total>",
                    file=sys.stderr,
                )
                return 2
            parsed = parse_legacy_spec(argv[i + 1])
            if parsed is None:
                print(
                    f"error: invalid --allow-legacy-shard '{argv[i + 1]}' "
                    f"(expected <workflow>:<job>=<max_total>)",
                    file=sys.stderr,
                )
                return 2
            key, cap = parsed
            allow_legacy_shards[key] = cap
            i += 2
            continue
        if arg in ("-h", "--help"):
            print(
                "Usage: sh scripts/check-ci-policy.sh "
                "[--default-branch <name>] "
                "[--allow-legacy-shard <workflow>:<job>=<max_total>]... "
                "[--allow-notarize-timeout <workflow>:<job>]... "
                "[--max-timeout <N>] [--no-require-timing] [--forbid-pr-cache-save] "
                "[--isolate-write-jobs <workflow>:<job>=<sha256>]... [--no-check-path-deps] "
                "[--check-native-glue] [--native-allowlist <file>] [repo_root]\n"
                "       sh scripts/check-ci-policy.sh --print-write-job-pin <workflow>:<job> [repo_root]\n"
                "       sh scripts/check-ci-policy.sh --print-native-allowlist [repo_root]\n"
                "       sh scripts/check-ci-policy.sh --self-test"
            )
            print(
                "\n[path-dep-escape] (default on; --no-check-path-deps turns it off): every pion.toml dependency path\n"
                "  and [workspace] member stays inside the repository root (git top-level of repo_root, else repo_root),\n"
                "  lexically and after symlinks (disk and HEAD tree); absolute paths are rejected, workspace globs\n"
                "  are expanded, and a symlinked pion.toml must point inside the repository.\n"
                "[native-std-bypass] (opt-in --check-native-glue, for application repositories): C/C++/ObjC/Swift\n"
                "  sources may not call native APIs that std/* or pion-native already cover:\n"
                + "".join(f"    {rid} (use {use}): {', '.join(syms)}\n" for rid, use, syms in NATIVE_RULES)
                + "  Comments, string literals and #error/#warning lines are ignored; symlinks that leave the\n"
                "  repository fail. --native-allowlist <file> holds existing debt as\n"
                "  <rel_posix_path>:<rule>=<max_count> lines (# comments); a count above its cap or a file/rule not\n"
                "  listed fails, and a cap above the actual count fails too ([native-std-bypass-ratchet]): lower it.\n"
                "  --print-native-allowlist prints the current baseline in that format."
            )
            return 0
        if arg.startswith("-"):
            print(f"error: unknown option: {arg}", file=sys.stderr)
            return 2
        if saw_root:
            print(f"error: unexpected extra argument: {arg}", file=sys.stderr)
            return 2
        repo_root = arg
        saw_root = True
        i += 1

    if print_native:
        if not os.path.isdir(repo_root):
            print(f"error: {repo_root}: not a directory", file=sys.stderr)
            return 2
        sys.stdout.write(format_native_allowlist(scan_native_glue(repo_root)))
        return 0
    if print_pin:
        wf, job = print_pin.split(":", 1)
        path = os.path.join(repo_root, ".github", "workflows", wf)
        try:
            with open(path, encoding="utf-8") as f:
                doc = parse_yaml(f.read())
        except (OSError, YamlParseError) as e:
            print(f"error: {path}: {e}", file=sys.stderr)
            return 1
        if not isinstance(doc, dict) or job not in (doc.get("jobs") or {}):
            print(f"error: no job {job} in {path}", file=sys.stderr)
            return 1
        print(write_job_pin(doc, job))
        return 0
    errors = check_repo(
        repo_root,
        allow_legacy_shards,
        default_branch,
        allow_notarize_timeouts,
        max_timeout=max_timeout,
        require_timing=require_timing,
        forbid_pr_cache_save=forbid_pr_cache_save,
        write_job_pins=write_job_pins,
    )
    if check_path_deps_on:
        errors.extend(check_path_deps(repo_root))
    if check_native:
        caps = {}
        if native_allowlist is not None:
            try:
                with open(native_allowlist, encoding="utf-8") as f:
                    caps, allow_errors = parse_native_allowlist(f.read(), native_allowlist)
            except (OSError, UnicodeDecodeError) as e:
                allow_errors = [f"{native_allowlist}: [native-std-bypass] cannot read allowlist ({e})"]
            if allow_errors:
                errors.extend(allow_errors)
                caps = None
        if caps is not None:
            errors.extend(check_native_glue(repo_root, caps))
    if errors:
        print(f"FAIL: CI policy violations found ({len(errors)}):", file=sys.stderr)
        for e in errors:
            print(f"  - {e}", file=sys.stderr)
        return 1
    print(f"PASS: CI policy check passed for {os.path.abspath(repo_root)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
PYEOF
