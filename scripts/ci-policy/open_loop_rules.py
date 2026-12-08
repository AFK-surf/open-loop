#!/usr/bin/env python3
"""Open Loop CI and version-pin consistency checks: open_loop_rules.py ROOT [--self-test]"""
import pathlib
import re
import sys

CI = ".github/workflows/ci.yml"
LANES = "scripts/ci-lanes.sh"
BEAMC = "scripts/fetch-beamc.sh"
BUILD = "scripts/build-server-beamc.sh"
OTP_SRC = "scripts/fetch-otp-src.sh"
PION = "scripts/pion-env.sh"
UI = "ui/pion.toml"
WEB = "ui/packages/loop_web/pion.toml"
AGENTS = "AGENTS.md"
HTTP_GLEAM = "server/src/open_loop/http.gleam"
UI_MODEL = "ui/packages/loop_core/src/model.pion"
FILES = [CI, LANES, BEAMC, BUILD, OTP_SRC, PION, UI, WEB, AGENTS, HTTP_GLEAM, UI_MODEL]


def strip_kills(text: str) -> str:
    return "\n".join(line for line in text.splitlines() if "kill " not in line and "wait " not in line)


def extract_pin(agents_text: str, key: str) -> str:
    m = re.search(rf"`{re.escape(key)}`:\s*`([^`]+)`", agents_text)
    if not m:
        raise ValueError(f"AGENTS.md missing pin {key}")
    return m.group(1)


def check(files: dict[str, str]) -> list[str]:
    errors = []

    def need(ok: bool, msg: str) -> None:
        if not ok:
            errors.append(msg)

    ci, lanes, agents = files[CI], files[LANES], files[AGENTS]
    jobs = re.findall(r"^  ([\w-]+):\s*$", ci.split("\njobs:\n", 1)[-1], re.M)
    need(jobs == ["ci"], f"ci.yml must have single job `ci`, found {jobs}")
    need(not re.search(r"^\s*(strategy|matrix):", ci, re.M), "ci.yml must not use strategy/matrix")
    need(re.findall(r"timeout-minutes: *(\S+)", ci) == ["3"], "ci.yml timeout-minutes must be 3")
    need("continue-on-error" not in ci, "ci.yml must not use continue-on-error")
    need("run: bash scripts/ci-lanes.sh\n" in ci, "ci.yml must run bash scripts/ci-lanes.sh")

    for name in (CI, LANES, BEAMC, BUILD):
        need("cargo" not in files[name], f"{name}: beamc must never be built from source")
        need(
            not re.search(r"[})]\s*\|\|\s*\w+=|\|\|\s*(true|:)\s*$", strip_kills(files[name]), re.M),
            f"{name}: failing status must not be swallowed",
        )

    for cmd in (
        "gleam format --check src test",
        "gleam build --warnings-as-errors",
        "gleam test",
        "scripts/build-server-beamc.sh",
        "scripts/smoke-beamc.sh",
        'grep -rn "Glass::liquid"',
        '"$PIONC" fmt --check',
        '"$PIONC" check --locked',
        '"$PIONC" test --locked --only-pkg "$ROOT/ui/packages/loop_core"',
        '"$PIONC" test --locked --only-pkg "$ROOT/ui/packages/loop_ui"',
        "scripts/build-web.sh",
    ):
        need(cmd in lanes, f"ci-lanes.sh missing required command: {cmd}")

    otp_ver = extract_pin(agents, "OTP_VERSION")
    gleam_ver = extract_pin(agents, "GLEAM_VERSION")
    rebar_ver = extract_pin(agents, "REBAR3_VERSION")
    beamc_ver = extract_pin(agents, "BEAMC_VERSION")
    pion_rev = extract_pin(agents, "PION_REV")
    invar_rev = extract_pin(agents, "INVAR_REV")

    need(f'OTP_VERSION: "{otp_ver}"' in ci, f"ci.yml OTP_VERSION != {otp_ver}")
    need(f'GLEAM_VERSION: "{gleam_ver}"' in ci, f"ci.yml GLEAM_VERSION != {gleam_ver}")
    need(f'REBAR3_VERSION: "{rebar_ver}"' in ci, f"ci.yml REBAR3_VERSION != {rebar_ver}")
    need(f"VERSION={otp_ver}\n" in files[OTP_SRC], f"fetch-otp-src.sh VERSION != {otp_ver}")
    need(f"VERSION={beamc_ver}\n" in files[BEAMC], f"fetch-beamc.sh VERSION != {beamc_ver}")
    need(f"beamc-{beamc_ver}" in files[BUILD], f"build-server-beamc.sh beamc version != {beamc_ver}")
    need(f"export PION_REV={pion_rev}\n" in files[PION], f"pion-env.sh PION_REV != {pion_rev}")
    need(f"export INVAR_REV={invar_rev}\n" in files[PION], f"pion-env.sh INVAR_REV != {invar_rev}")

    for manifest_name in (UI, WEB):
        revs = set(re.findall(r'AFK-surf/invar\.git",\s*rev\s*=\s*"([0-9a-f]+)"', files[manifest_name]))
        need(revs == {invar_rev}, f"{manifest_name} invar rev {revs} != {invar_rev}")

    # Route parity guard: http.gleam must dispatch all /api/v1/* business routes via ops.match_route,
    # allowing only the /api/v1/events SSE stream outside ops.gleam.
    http_src = files[HTTP_GLEAM]
    need("ops.match_route(" in http_src, f"{HTTP_GLEAM} must dispatch /api/v1/* through ops.match_route")
    hand_api_routes = re.findall(r'\["api",\s*"v1",\s*"([^"]+)"', http_src)
    extra_routes = [r for r in hand_api_routes if r != "events"]
    need(not extra_routes, f"{HTTP_GLEAM} bypasses ops.gleam with hand-written /api/v1/ routes: {extra_routes}")

    # Single-source state machine guard: UI must not duplicate server state-machine transitions.
    need(
        not re.search(r"\bfn\s+transition\s*\(", files[UI_MODEL]),
        f"{UI_MODEL} must not duplicate server state-machine fn transition()",
    )

    return errors


def self_test(root: pathlib.Path) -> int:
    base = {f: (root / f).read_text(encoding="utf-8") for f in FILES}
    assert not check(base), f"expected clean repo, got {check(base)}"

    muts = [
        ("matrix rejected", CI, lambda s: s + "\n    strategy:\n      matrix: { a: [1] }\n"),
        ("timeout > 3 rejected", CI, lambda s: s.replace("timeout-minutes: 3", "timeout-minutes: 10")),
        ("pin drift rejected", PION, lambda s: s.replace("export PION_REV=", "export PION_REV=deadbeef")),
        ("cargo rejected", BUILD, lambda s: s + "\ncargo build\n"),
        ("hand-written api route rejected", HTTP_GLEAM, lambda s: s + '\n    Get, ["api", "v1", "secret"] -> todo\n'),
        ("duplicate ui state machine rejected", UI_MODEL, lambda s: s + "\npub fn transition() -> Unit { () }\n"),
    ]
    for label, target, fn in muts:
        mut = dict(base)
        mut[target] = fn(mut[target])
        errs = check(mut)
        if not errs:
            print(f"FAIL self-test: {label}", file=sys.stderr)
            return 1
        print(f"PASS {label}")
    print("open_loop_rules self-test: ok")
    return 0


def main() -> int:
    root = pathlib.Path(sys.argv[1])
    if len(sys.argv) > 2 and sys.argv[2] == "--self-test":
        return self_test(root)
    files = {f: (root / f).read_text(encoding="utf-8") for f in FILES}
    errs = check(files)
    if errs:
        for e in errs:
            print(f"ci-policy error: {e}", file=sys.stderr)
        return 1
    print("open_loop_rules: ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
