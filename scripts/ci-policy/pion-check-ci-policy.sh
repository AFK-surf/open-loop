#!/bin/sh
# Vendored verbatim from AFK-surf/pion scripts/check-ci-policy.sh @ 2a7e43f0e3ffe6346edc1f1ee2030ff8d247ebdf (MIT).
# Static CI policy linter for Pion ecosystem GitHub Actions workflows.
# Zero external dependencies (POSIX sh + Python 3 standard library; no PyYAML).
#
# Usage:
#   sh scripts/check-ci-policy.sh [--default-branch <name>] [--allow-legacy-shard <workflow>:<job>=<max_total>]... [--allow-notarize-timeout <workflow>:<job>]...
#                                 [--max-timeout <N>] [--no-require-timing] [--forbid-pr-cache-save] [repo_root]
#   sh scripts/check-ci-policy.sh --self-test
#
# Defaults are the Pion profile (`timeout-minutes <= 3`, JOB_START_EPOCH + `CI duration > 60s` timing).
# Other org repositories keep every org-wide hard rule but may pass `--max-timeout 5 --no-require-timing`.
# Org-wide rules: [timeout] [no-shard] [cache-warm] [cache-negation] [shell-wait] [concurrency]
# [concurrency-main] [macos-image-version] [empty-env-image-version]; opt-in: [pr-cache-save].
set -eu

exec python3 - "$@" <<'PYEOF'
import copy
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


def parse_yaml(text: str):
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


def compute_matrix_total_jobs(matrix: dict):
    """Return total expanded matrix job count (Cartesian product + added include items), or None if non-static."""
    base_axes = {
        k: v for k, v in matrix.items() if k not in ("include", "exclude")
    }
    combos = [{}]
    for k, v in base_axes.items():
        if not isinstance(v, list):
            return None
        if len(v) == 0:
            combos = []
            break
        next_combos = []
        for c in combos:
            for item in v:
                nc = dict(c)
                nc[k] = item
                next_combos.append(nc)
                if len(next_combos) > 10000:
                    return 10001
        combos = next_combos

    total = len(combos) if base_axes else 0
    inc = matrix.get("include")
    if inc is not None:
        if not isinstance(inc, list):
            return None
        for item in inc:
            if not isinstance(item, dict):
                return None
            if not base_axes:
                total += 1
                continue
            shared_keys = [k for k in base_axes if k in item]
            if not shared_keys:
                # Merges into all existing combos without adding new jobs
                continue
            matched = any(
                all(c.get(k) == item.get(k) for k in shared_keys) for c in combos
            )
            if not matched:
                total += 1
    return total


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


def check_workflow_file(
    wf_path: str,
    allow_legacy_shards: dict,
    default_branch: str = "main",
    allow_notarize_timeouts=None,
    max_timeout: int = 3,
    require_timing: bool = True,
    forbid_pr_cache_save: bool = False,
):
    if allow_notarize_timeouts is None:
        allow_notarize_timeouts = set()
    errors = []
    wf_name = os.path.basename(wf_path)
    try:
        with open(wf_path, "r", encoding="utf-8") as f:
            content = f.read()
    except OSError as e:
        return [f"{wf_name}: failed to read workflow: {e}"]

    try:
        doc = parse_yaml(content)
    except YamlParseError as e:
        return [f"{wf_name}: YAML parse error (fail-closed): {e}"]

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
            if isinstance(matrix, dict):
                legacy_key = f"{wf_name}:{job_id}"
                max_legacy = allow_legacy_shards.get(legacy_key)
                has_forbidden_key = False
                for mk in matrix.keys():
                    if mk.lower() in FORBIDDEN_MATRIX_KEYS:
                        has_forbidden_key = True
                        if max_legacy is None:
                            errors.append(
                                f"{loc}: [no-shard] forbidden `strategy.matrix.{mk}` key; NEVER "
                                f"split CI jobs or add matrix shards — optimize inside the "
                                f"existing single job"
                            )
                if has_forbidden_key and max_legacy is not None:
                    total_jobs = compute_matrix_total_jobs(matrix)
                    if total_jobs is None:
                        errors.append(
                            f"{loc}: [no-shard] legacy shard matrix must be statically expandable "
                            f"(cap={max_legacy})"
                        )
                    elif total_jobs > max_legacy:
                        errors.append(
                            f"{loc}: [no-shard] legacy shard matrix expands to {total_jobs} total "
                            f"jobs, exceeding allowlist cap of {max_legacy}"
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

        # Reusable workflow calls skip runner-step/timeout checks
        if "uses" in job and job["uses"] is not None:
            continue

        steps = job.get("steps")
        if not isinstance(steps, list) or not steps:
            errors.append(f"{loc}: [timing] job has no steps")
            steps = []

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
                # Every non-tag/dispatch-gated middle `run:` step MUST explicitly set timeout-minutes <= max,
                # and at least one middle `run:` step must be tag/dispatch-gated (for external notarization).
                middle_steps = steps[1:-1] if len(steps) >= 3 else []
                middle_run_steps = [
                    (idx, st)
                    for idx, st in enumerate(middle_steps, 2)
                    if isinstance(st, dict)
                    and isinstance(st.get("run"), str)
                    and st.get("run").strip() != ""
                ]
                gated_runs = [
                    (idx, st)
                    for idx, st in middle_run_steps
                    if is_release_gated_if(st.get("if"))
                ]
                ungated_runs = [
                    (idx, st)
                    for idx, st in middle_run_steps
                    if not is_release_gated_if(st.get("if"))
                ]
                if not ungated_runs:
                    errors.append(
                        f"{loc}: [timeout] notarization-allowed job must have at least one "
                        f"build/test `run:` step with explicit `timeout-minutes <= {max_timeout}`"
                    )
                for st_idx, st in ungated_runs:
                    if not is_step_timeout_le_max(st, max_timeout):
                        st_name = st.get("name") or f"step {st_idx}"
                        errors.append(
                            f"{loc}: [timeout] non-release-gated `run:` step `{st_name}` MUST "
                            f"explicitly set integer `timeout-minutes <= {max_timeout}`"
                        )
                if not gated_runs:
                    errors.append(
                        f"{loc}: [timeout] notarization-allowed job must contain at least one "
                        f"tag/workflow_dispatch-gated `run:` step"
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

    return errors


def check_repo(
    repo_root: str,
    allow_legacy_shards: dict,
    default_branch=None,
    allow_notarize_timeouts=None,
    max_timeout: int = 3,
    require_timing: bool = True,
    forbid_pr_cache_save: bool = False,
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
            )
        )
    return all_errors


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
        run: echo "JOB_START_EPOCH=$(date +%s)" >> "$GITHUB_ENV"
      - uses: actions/checkout@v4
      - name: Build and test
        timeout-minutes: 3
        run: pionc test
      - name: Notarize macOS bundle
        if: startsWith(github.ref, 'refs/tags/')
        run: xcrun notarytool submit dist/app.zip --wait
      - name: Check 60s duration target
        if: ${{ always() }}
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
                "notary-missing-gated-step",
                GOOD_NOTARY_AND_REUSABLE.replace(
                    "      - name: Notarize macOS bundle\n        if: startsWith(github.ref, 'refs/tags/')\n        run: xcrun notarytool submit dist/app.zip --wait\n",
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
                "    runs-on: ${{ matrix.os }}\n    strategy:\n      matrix:\n        os: [ubuntu-latest]\n        target: [linux, macos]\n",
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

    print(
        f"PASS: check-ci-policy.sh --self-test "
        f"({len(positives) + 2 + len(org_positives)} positive + "
        f"{len(NEGATIVE_CASES) + len(NOTARY_NEGATIVES) + 1 + len(anchor_fail_cases) + len(org_negatives)} negative "
        f"+ {len(cli_results)} CLI + branch, legacy-cap & yaml-anchor cases)"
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
        if arg == "--forbid-pr-cache-save":
            forbid_pr_cache_save = True
            i += 1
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
                "[--max-timeout <N>] [--no-require-timing] [--forbid-pr-cache-save] [repo_root]\n"
                "       sh scripts/check-ci-policy.sh --self-test"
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

    errors = check_repo(
        repo_root,
        allow_legacy_shards,
        default_branch,
        allow_notarize_timeouts,
        max_timeout=max_timeout,
        require_timing=require_timing,
        forbid_pr_cache_save=forbid_pr_cache_save,
    )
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
