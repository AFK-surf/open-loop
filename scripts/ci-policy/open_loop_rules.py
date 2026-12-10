#!/usr/bin/env python3
"""Open Loop CI, deploy, and version-pin consistency checks: open_loop_rules.py ROOT [--self-test]"""
import pathlib
import re
import sys

CI = ".github/workflows/ci.yml"
DEPLOY = ".github/workflows/deploy.yml"
LANES = "scripts/ci-lanes.sh"
LINTER = "scripts/ci-policy/pion-check-ci-policy.sh"
BEAMC = "scripts/fetch-beamc.sh"
BUILD = "scripts/build-server-beamc.sh"
OTP_SRC = "scripts/fetch-otp-src.sh"
PION = "scripts/pion-env.sh"
UI = "ui/pion.toml"
WEB = "ui/packages/loop_web/pion.toml"
AGENTS = "AGENTS.md"
HTTP_GLEAM = "server/src/open_loop/http.gleam"
UI_MODEL = "ui/packages/loop_core/src/model.pion"
DOCKERFILE = "deploy/railway/Dockerfile"
RAILWAY_TOML = "deploy/railway/railway.toml"
FILES = [
    CI,
    DEPLOY,
    LANES,
    LINTER,
    BEAMC,
    BUILD,
    OTP_SRC,
    PION,
    UI,
    WEB,
    AGENTS,
    HTTP_GLEAM,
    UI_MODEL,
    DOCKERFILE,
    RAILWAY_TOML,
]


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

    workflows = sorted(f for f in files if f.startswith(".github/workflows/"))
    need(workflows == [CI, DEPLOY], f"workflows must be {[CI, DEPLOY]}, found {workflows}")

    ci, deploy, lanes, agents = files[CI], files[DEPLOY], files[LANES], files[AGENTS]
    jobs = re.findall(r"^  ([\w-]+):\s*$", ci.split("\njobs:\n", 1)[-1], re.M)
    need(jobs == ["ci-policy", "ci"], f"ci.yml must have the `ci-policy` gate and single job `ci`, found {jobs}")

    # `ci-policy` only calls the org-wide linter; it runs the same AFK-surf/pion revision as the
    # vendored copy that scripts/check-ci-policy.sh runs locally, with the same arguments.
    policy = re.search(
        r"^  ci-policy:\n    uses: AFK-surf/pion/\.github/workflows/reusable-ci-policy\.yml@([0-9a-f]{40})\n"
        r"    with:\n      policy-ref: ([0-9a-f]{40})\n      max-timeout: 10\n      forbid-pr-cache-save: true\n\n",
        ci,
        re.M,
    )
    need(policy is not None, "ci.yml `ci-policy` must call reusable-ci-policy.yml@<sha> with policy-ref, max-timeout: 10, forbid-pr-cache-save: true")
    if policy:
        sha = policy.group(1)
        need(policy.group(2) == sha, "ci.yml `ci-policy` policy-ref must equal the reusable workflow sha")
        need(
            f"AFK-surf/pion scripts/check-ci-policy.sh @ {sha} (MIT)" in files[LINTER],
            f"{LINTER} must be vendored from the `ci-policy` sha {sha}",
        )
        for wf_name, wf_text in ((CI, ci), (DEPLOY, deploy)):
            pins = set(re.findall(r"uses: AFK-surf/pion/\.github/actions/setup-pion@(\S+)", wf_text))
            need(pins == {sha}, f"{wf_name} setup-pion must be pinned to the `ci-policy` sha {sha}, found {pins}")
    need(
        "cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}\n" in ci,
        "ci.yml must never cancel runs on main (they keep the caches warm)",
    )
    need(not re.search(r"^\s*(strategy|matrix):", ci, re.M), "ci.yml must not use strategy/matrix")
    # The one step allowed a timeout of its own and continue-on-error is the best-effort cache prune.
    prune = step_block(ci, "Prune superseded server build caches (main keeps 2)")
    need(re.findall(r"timeout-minutes: *(\S+)", ci.replace(prune, "")) == ["3"], "ci.yml timeout-minutes must be 3")
    need("continue-on-error" not in ci.replace(prune, ""), "ci.yml must not use continue-on-error")
    need("run: bash scripts/ci-lanes.sh\n" in ci, "ci.yml must run bash scripts/ci-lanes.sh")

    # Source-keyed caches are written from main only: setup-pion saves the Pion CAS on the default
    # branch unless `save-on-pr` overrides it, and the server build cache needs an explicit ref guard.
    need(
        not re.search(r"^\s*save-on-pr:\s*['\"]?true", ci, re.M | re.I),
        "ci.yml setup-pion must not set `save-on-pr: true` (the Pion CAS is saved on main only)",
    )
    server_save = re.search(r"^      - name: Save Gleam packages, build and beamc objects\n(.*?)(?=^      - |\Z)", ci, re.M | re.S)
    need(
        server_save is not None
        and "server/build/beamc-cache" in server_save.group(1)
        and re.search(r"^        if: github\.ref == 'refs/heads/main' &&", server_save.group(1), re.M) is not None,
        "ci.yml `Save Gleam packages, build and beamc objects` must save server/build/beamc-cache under `if: github.ref == 'refs/heads/main' && ...`",
    )

    # The server build cache stays bounded: the trim keeps only the beamc objects this build used (marked
    # right after the restore, trimmed before the save), and main keeps the newest 2 `server-v1-*` entries.
    # The prune is best-effort (1 minute, continue-on-error), deletes on main only, and is the only reason
    # for the job's `actions: write`.
    restore_at = ci.find("      - name: Restore Gleam packages, build and beamc objects\n")
    mark_at = ci.find("run: sh scripts/ci-trim-beamc-cache.sh mark ")
    lanes_at = ci.find("run: bash scripts/ci-lanes.sh\n")
    trim_at = ci.find("sh scripts/ci-trim-beamc-cache.sh trim ")
    save_at = ci.find("      - name: Save Gleam packages, build and beamc objects\n")
    need(-1 not in (restore_at, mark_at, lanes_at, trim_at, save_at)
         and restore_at < mark_at < lanes_at < trim_at < save_at,
         "ci.yml must mark server/build/beamc-cache after its restore and trim it after the lanes, before the save")
    for cmd in ("run: sh scripts/ci-trim-beamc-cache.sh mark ", "sh scripts/ci-trim-beamc-cache.sh trim "):
        line = ci[ci.find(cmd):].split("\n", 1)[0] if cmd in ci else ""
        need("server/build/beamc-cache" in line, f"ci.yml: `{cmd.strip()}` must cover server/build/beamc-cache")
    # The prune (up to ~50 s when the cache API is slow) runs after the Pion CAS save, never eating its budget.
    pion_save_at = ci.find("      - name: Save Pion CAS and git dependency cache")
    need(prune != "" and -1 < pion_save_at < ci.find(prune), "ci.yml: the cache prune must run after the Pion CAS save")
    need(server_save is not None and "        id: server-save\n" in server_save.group(1),
         "ci.yml: the server cache save step must have `id: server-save` (the prune's gate)")
    need("        if: steps.server-save.outcome == 'success' || github.event_name == 'pull_request'\n" in prune
         and "        continue-on-error: true\n" in prune
         and "        timeout-minutes: 1\n" in prune
         and "          PRUNE_DRY_RUN: ${{ github.event_name == 'pull_request' && '1' || '0' }}\n" in prune
         and 'run: sh scripts/ci-prune-caches.sh "$(( $(date +%s) + 50 ))" 2 '
             '"server-v1-${{ runner.os }}-${{ env.OTP_VERSION }}-${{ env.GLEAM_VERSION }}-"\n' in prune,
         "ci.yml `Prune superseded server build caches (main keeps 2)` must keep 2 server-v1 entries per pins, "
         "after a successful save (dry run on pull requests), within 1 minute and continue-on-error")
    need(re.findall(r"^ *actions: *(\S+)", ci, re.M) == ["write"]
         and "    permissions:\n      contents: read\n      actions: write" in ci
         and "\npermissions:\n  contents: read\n\n" in ci,
         "ci.yml: only the ci job gets `actions: write` (for the cache prune); the workflow stays contents: read")

    # deploy.yml is a deployment workflow (not PR CI): main + workflow_dispatch only,
    # fork-guarded, single job, non-cancelling concurrency, 10m timeout, never builds beamc.
    deploy_on = deploy.split("\non:\n", 1)[-1].split("\n\n", 1)[0]
    need(
        re.findall(r"^  ([\w-]+):", deploy_on, re.M) == ["push", "workflow_dispatch"]
        and re.findall(r"^    ([\w-]+):", deploy_on, re.M) == ["branches", "paths-ignore"]
        and "    branches: [main]\n" in deploy_on,
        f"{DEPLOY} must trigger only on push to main and workflow_dispatch",
    )
    deploy_jobs = re.findall(r"^  ([\w-]+):\s*$", deploy.split("\njobs:\n", 1)[-1], re.M)
    need(deploy_jobs == ["deploy"], f"{DEPLOY} must have single job `deploy`, found {deploy_jobs}")
    need(not re.search(r"^\s*(strategy|matrix):", deploy, re.M), f"{DEPLOY} must not use strategy/matrix")
    need("continue-on-error" not in deploy, f"{DEPLOY} must not use continue-on-error")
    need("    if: github.repository == 'AFK-surf/open-loop'\n" in deploy, f"{DEPLOY}: forks must never deploy")
    need("cancel-in-progress: false" in deploy, f"{DEPLOY}: never cancel a deployment in progress")
    need(re.findall(r"timeout-minutes: *(\S+)", deploy) == ["10"], f"{DEPLOY}: timeout-minutes must be 10")
    need("cargo" not in deploy, f"{DEPLOY}: beamc must never be built from source")
    need('healthcheckPath = "/healthz"' in files[RAILWAY_TOML], f"{RAILWAY_TOML} must check /healthz")
    need("ca-certificates" in files[DOCKERFILE], f"{DOCKERFILE} must install ca-certificates for TLS")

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

    for wf_name, wf_text in ((CI, ci), (DEPLOY, deploy)):
        need(f'OTP_VERSION: "{otp_ver}"' in wf_text, f"{wf_name} OTP_VERSION != {otp_ver}")
        need(f'GLEAM_VERSION: "{gleam_ver}"' in wf_text, f"{wf_name} GLEAM_VERSION != {gleam_ver}")
        need(f'REBAR3_VERSION: "{rebar_ver}"' in wf_text, f"{wf_name} REBAR3_VERSION != {rebar_ver}")
    need(f"VERSION={otp_ver}\n" in files[OTP_SRC], f"fetch-otp-src.sh VERSION != {otp_ver}")
    need(f"VERSION={beamc_ver}\n" in files[BEAMC], f"fetch-beamc.sh VERSION != {beamc_ver}")
    need(f"beamc-{beamc_ver}" in files[BUILD], f"build-server-beamc.sh beamc version != {beamc_ver}")
    need(f"export PION_REV={pion_rev}\n" in files[PION], f"pion-env.sh PION_REV != {pion_rev}")
    need(f"export INVAR_REV={invar_rev}\n" in files[PION], f"pion-env.sh INVAR_REV != {invar_rev}")

    for manifest_name in (UI, WEB):
        revs = set(re.findall(r'AFK-surf/invar\.git",\s*rev\s*=\s*"([0-9a-f]+)"', files[manifest_name]))
        need(revs == {invar_rev}, f"{manifest_name} invar rev {revs} != {invar_rev}")

    # Route parity guard: http.gleam must dispatch all /api/v1/* business routes via ops.match_route,
    # allowing only transport/auth handlers (/api/v1/events SSE and /api/v1/auth/* browser sessions).
    http_src = files[HTTP_GLEAM]
    need("ops.match_route(" in http_src, f"{HTTP_GLEAM} must dispatch /api/v1/* through ops.match_route")
    hand_api_routes = re.findall(r'\["api",\s*"v1",\s*"([^"]+)"', http_src)
    extra_routes = [r for r in hand_api_routes if r not in ("events", "auth")]
    need(not extra_routes, f"{HTTP_GLEAM} bypasses ops.gleam with hand-written /api/v1/ routes: {extra_routes}")

    # Single-source state machine guard: UI must not duplicate server state-machine transitions.
    need(
        not re.search(r"\bfn\s+transition\s*\(", files[UI_MODEL]),
        f"{UI_MODEL} must not duplicate server state-machine fn transition()",
    )

    return errors


def load_files(root: pathlib.Path) -> dict[str, str]:
    files = {f: (root / f).read_text(encoding="utf-8") for f in FILES}
    for path in sorted((root / ".github/workflows").iterdir()):
        if path.is_file():
            files.setdefault(f".github/workflows/{path.name}", path.read_text(encoding="utf-8"))
    return files


def step_block(text: str, name: str) -> str:
    """The step `- name: <name>` of a workflow up to the next step ("" without it)."""
    m = re.search(r"^      - name: " + re.escape(name) + r"\n(.*?)(?=^      - |\Z)", text, re.M | re.S)
    return m.group(0) if m else ""


def self_test(root: pathlib.Path) -> int:
    base = load_files(root)
    assert not check(base), f"expected clean repo, got {check(base)}"

    muts = [
        ("matrix rejected", CI, lambda s: s + "\n    strategy:\n      matrix: { a: [1] }\n"),
        ("second ci job rejected", CI, lambda s: s + "\n  extra:\n    runs-on: ubuntu-latest\n"),
        ("ci-policy unpinned rejected", CI, lambda s: re.sub(r"reusable-ci-policy\.yml@\w+", "reusable-ci-policy.yml@main", s)),
        ("ci-policy ref drift rejected", CI, lambda s: re.sub(r"policy-ref: \w+", "policy-ref: " + "0" * 40, s)),
        ("ci-policy PR saves allowed rejected", CI, lambda s: s.replace("forbid-pr-cache-save: true", "forbid-pr-cache-save: false")),
        ("setup-pion PR CAS save rejected", CI, lambda s: s.replace("          mode: save\n", "          mode: save\n          save-on-pr: true\n", 1)),
        ("server cache save on PR rejected", CI, lambda s: s.replace("if: github.ref == 'refs/heads/main' && steps.server-build", "if: steps.server-build", 1)),
        ("server cache save guard removed rejected", CI, lambda s: re.sub(r"(Save Gleam packages, build and beamc objects\n(?:        id: [^\n]*\n)?)        if: [^\n]*\n", r"\1", s, count=1)),
        ("server cache save step renamed rejected", CI, lambda s: s.replace("Save Gleam packages, build and beamc objects", "Save server cache", 1)),
        ("setup-pion drift rejected", DEPLOY, lambda s: re.sub(r"setup-pion@\w+", "setup-pion@main", s)),
        ("vendored linter drift rejected", LINTER, lambda s: s.replace(" @ ", " @ x", 1)),
        ("main cancellation rejected", CI, lambda s: s.replace("cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}", "cancel-in-progress: true")),
        ("timeout > 3 rejected", CI, lambda s: s.replace("timeout-minutes: 3", "timeout-minutes: 10")),
        ("continue-on-error outside the prune rejected", CI, lambda s: s.replace("        id: lanes\n", "        id: lanes\n        continue-on-error: true\n", 1)),
        ("step timeout outside the prune rejected", CI, lambda s: s.replace("        id: lanes\n", "        id: lanes\n        timeout-minutes: 2\n", 1)),
        ("prune timeout raised rejected", CI, lambda s: s.replace("        timeout-minutes: 1\n", "        timeout-minutes: 3\n", 1)),
        ("prune that fails the job rejected", CI, lambda s: s.replace("        continue-on-error: true\n", "", 1)),
        ("prune deleting on pull requests rejected", CI, lambda s: s.replace("          PRUNE_DRY_RUN: ${{ github.event_name == 'pull_request' && '1' || '0' }}\n", "", 1)),
        ("prune keeping 1 rejected", CI, lambda s: s.replace('+ 50 ))" 2 "server-v1-', '+ 50 ))" 1 "server-v1-', 1)),
        ("prune without a gate rejected", CI, lambda s: s.replace("        if: steps.server-save.outcome == 'success' || github.event_name == 'pull_request'\n", "", 1)),
        ("server beamc cache unmarked rejected", CI, lambda s: s.replace('mark "$RUNNER_TEMP/beamc-cache-trim" server/build/beamc-cache', 'mark "$RUNNER_TEMP/beamc-cache-trim" other', 1)),
        ("server beamc cache untrimmed rejected", CI, lambda s: s.replace('trim "$RUNNER_TEMP/beamc-cache-trim" server/build/beamc-cache', 'trim "$RUNNER_TEMP/beamc-cache-trim" other', 1)),
        ("prune before the Pion CAS save rejected", CI, lambda s: s.replace("      - name: Save Pion CAS and git dependency cache", "      - name: Saved Pion CAS and git dependency cache", 1)),
        ("trim removed rejected", CI, lambda s: s.replace("sh scripts/ci-trim-beamc-cache.sh trim ", "true ", 1)),
        ("mark removed rejected", CI, lambda s: s.replace("run: sh scripts/ci-trim-beamc-cache.sh mark ", "run: true ", 1)),
        ("actions: write for the workflow rejected", CI, lambda s: s.replace("\npermissions:\n  contents: read\n", "\npermissions:\n  contents: read\n  actions: write\n", 1)),
        ("deploy on PR rejected", DEPLOY, lambda s: s.replace("  workflow_dispatch:\n", "  pull_request:\n  workflow_dispatch:\n")),
        ("deploy on any branch rejected", DEPLOY, lambda s: s.replace("    branches: [main]\n", "    branches: ['**']\n")),
        ("deploy from forks rejected", DEPLOY, lambda s: s.replace("    if: github.repository == 'AFK-surf/open-loop'\n", "")),
        ("deploy cancel midway rejected", DEPLOY, lambda s: s.replace("cancel-in-progress: false", "cancel-in-progress: true")),
        ("second deploy job rejected", DEPLOY, lambda s: s + "\n  extra:\n    runs-on: ubuntu-latest\n"),
        ("deploy timeout drift rejected", DEPLOY, lambda s: s.replace("timeout-minutes: 10", "timeout-minutes: 30")),
        ("deploy pin drift rejected", DEPLOY, lambda s: s.replace('OTP_VERSION: "', 'OTP_VERSION: "9')),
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
    files = load_files(root)
    errs = check(files)
    if errs:
        for e in errs:
            print(f"ci-policy error: {e}", file=sys.stderr)
        return 1
    print("open_loop_rules: ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
