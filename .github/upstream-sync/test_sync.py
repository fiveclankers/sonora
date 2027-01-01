#!/usr/bin/env python3
"""Simulated end-to-end and unit tests for Sonora fork upstream-sync."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SYNC_DIR = Path(__file__).resolve().parent
REPO_ROOT = SYNC_DIR.parent.parent
CONFIG_PATH = SYNC_DIR / "config.json"

sys.path.insert(0, str(SYNC_DIR))
import sync  # noqa: E402


MOCK_GH_SCRIPT = """#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

state_path = Path(os.environ["MOCK_GH_STATE"])
state = json.loads(state_path.read_text(encoding="utf-8"))
args = sys.argv[1:]
state["calls"].append(args)

def save():
    state_path.write_text(json.dumps(state, indent=2), encoding="utf-8")

def flag(name, default=""):
    if name in args:
        idx = args.index(name)
        if idx + 1 < len(args):
            return args[idx + 1]
    return default

cmd = args[:2]

if cmd == ["workflow", "run"]:
    if state.get("fail_workflow_run"):
        save()
        print("HTTP 403: workflow dispatch denied", file=sys.stderr)
        sys.exit(1)
    state["dispatches"].append(args)
    save()
    sys.exit(0)

if cmd == ["pr", "list"]:
    head = flag("--head")
    base = flag("--base")
    st = flag("--state", "open")
    matching = [
        pr for pr in state["prs"]
        if pr["state"] == st and (not head or pr["head"] == head) and (not base or pr["base"] == base)
    ]
    save()
    print(json.dumps(matching))
    sys.exit(0)

if cmd == ["pr", "create"]:
    if state.get("fail_pr_create"):
        save()
        print("GraphQL: GitHub Actions is not permitted to create or approve pull requests", file=sys.stderr)
        sys.exit(1)
    num = len(state["prs"]) + 1
    url = f"https://github.com/fiveclankers/sonora/pull/{num}"
    state["prs"].append({
        "isCrossRepository": False, "author": {"login": "app/github-actions"},
        "number": num,
        "url": url,
        "head": flag("--head"),
        "base": flag("--base"),
        "title": flag("--title"),
        "body": flag("--body"),
        "state": "open",
    })
    save()
    print(url)
    sys.exit(0)

if cmd == ["pr", "edit"]:
    num = int(args[2])
    for pr in state["prs"]:
        if pr["number"] == num:
            pr["title"] = flag("--title", pr["title"])
            pr["body"] = flag("--body", pr["body"])
    save()
    sys.exit(0)

if cmd == ["pr", "close"]:
    num = int(args[2])
    for pr in state["prs"]:
        if pr["number"] == num:
            pr["state"] = "closed"
    save()
    sys.exit(0)

if cmd == ["issue", "list"]:
    st = flag("--state", "open")
    matching = [i for i in state["issues"] if i["state"] == st]
    save()
    print(json.dumps(matching))
    sys.exit(0)

if cmd == ["issue", "create"]:
    if state.get("fail_issue_create"):
        save()
        print("HTTP 410: Issues are disabled", file=sys.stderr)
        sys.exit(1)
    num = len(state["issues"]) + 1
    url = f"https://github.com/fiveclankers/sonora/issues/{num}"
    state["issues"].append({
        "number": num,
        "url": url,
        "title": flag("--title"),
        "body": flag("--body"),
        "state": "open",
    })
    save()
    print(url)
    sys.exit(0)

if cmd == ["issue", "edit"]:
    num = int(args[2])
    for issue in state["issues"]:
        if issue["number"] == num:
            issue["title"] = flag("--title", issue["title"])
            issue["body"] = flag("--body", issue["body"])
    save()
    sys.exit(0)

if cmd == ["issue", "close"]:
    num = int(args[2])
    for issue in state["issues"]:
        if issue["number"] == num:
            issue["state"] = "closed"
    save()
    sys.exit(0)

save()
print(f"Unhandled mock gh command: {args}", file=sys.stderr)
sys.exit(2)
"""


def run_git(cwd: Path, *args: str, email: str = "dev@example.com", name: str = "Dev") -> str:
    proc = subprocess.run(
        ["git", "-C", str(cwd), "-c", f"user.name={name}", "-c", f"user.email={email}", *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def write_files(root: Path, files: dict[str, str]) -> None:
    for rel, content in files.items():
        target = root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")


def seed_minimal_sonora_tree(root: Path) -> None:
    write_files(
        root,
        {
            ".github/workflows/fork-release.yml": "name: Fork Release\n# fiveclankers/sonora\n",
            "Cargo.toml": '[workspace.dependencies]\nbitchord_connect = { path = "crates/bitchord_connect" }\n',
            "Cargo.lock": "# lock\n",
            "CHANGELOG.md": "# Changelog\n\n### Added\n\n- Base item\n\n### Fixed\n\n- Base fix\n",
            "crates/bitchord_connect/Cargo.toml": '[package]\nname = "bitchord_connect"\n',
            "crates/state/Cargo.toml": '[dependencies]\nbitchord_connect = { workspace = true }\n',
            "crates/state/src/bitchord.rs": "pub struct BitChordConnect;\n",
            "crates/state/src/bitchord/phone.rs": "// phone\n",
            "crates/state/src/bitchord/transport_test.rs": "// test\n",
            "crates/state/src/lib.rs": (
                "mod bitchord;\n"
                "pub bitchord: Entity<BitChordConnect>\n"
                "devices.follow_phone(&bitchord, cx);\n"
            ),
            "crates/state/src/playback.rs": "devices.read(cx).enqueue_phone(tracks, cx)\n",
            "crates/state/src/updates/mod.rs": (
                'const RELEASES: &str = "https://api.github.com/repos/fiveclankers/sonora/releases";\n'
                '.or_else(|| rest.strip_prefix("fork."))\n'
                "fn fork_revisions_compare_numerically_within_a_release() {}\n"
            ),
            "crates/views/src/chrome/bitchord_connect.rs": "pub struct BitChordConnectPanel;\n",
            "crates/views/src/chrome/mod.rs": "mod bitchord_connect;\npub(crate) use bitchord_connect::BitChordConnectPanel;\n",
            "crates/views/src/chrome/player_bar.rs": "BitChordConnectButton::new\n",
            "crates/views/src/root.rs": "BitChordConnectPanel\noverlays.mount(&self.bitchord_connect, window, cx)\n",
            "crates/ui/src/shader.rs": "pub fn compile() {}\n",
            "docs/PRIVACY.md": "# Privacy\n",
        },
    )


class SonoraHarness:
    def __init__(self, tmp: Path) -> None:
        self.tmp = tmp
        self.tmp.mkdir(parents=True, exist_ok=True)
        self.upstream_bare = tmp / "upstream.git"
        self.origin_bare = tmp / "origin.git"
        self.upstream_work = tmp / "upstream-work"
        self.fork_work = tmp / "fork-work"
        self.gh_state_path = tmp / "gh-state.json"
        self.gh_bin = tmp / "mock-gh"

        self.gh_bin.write_text(MOCK_GH_SCRIPT, encoding="utf-8")
        self.gh_bin.chmod(0o755)
        self.reset_gh_state()

        subprocess.run(["git", "init", "--bare", "-b", "main", str(self.upstream_bare)], check=True, capture_output=True)
        subprocess.run(["git", "init", "--bare", "-b", "main", str(self.origin_bare)], check=True, capture_output=True)

        subprocess.run(["git", "clone", str(self.upstream_bare), str(self.upstream_work)], check=True, capture_output=True)
        run_git(self.upstream_work, "checkout", "-B", "main")
        seed_minimal_sonora_tree(self.upstream_work)
        run_git(self.upstream_work, "add", "-A")
        run_git(self.upstream_work, "commit", "-m", "upstream base")
        run_git(self.upstream_work, "push", "-u", "origin", "main")

        subprocess.run(["git", "clone", str(self.upstream_bare), str(self.fork_work)], check=True, capture_output=True)
        run_git(self.fork_work, "remote", "set-url", "origin", str(self.origin_bare))
        # Fork also touches CHANGELOG.md at the top (testing overlap_exclude_globs)
        write_files(
            self.fork_work,
            {
                "CHANGELOG.md": "# Changelog\n\n### Added\n\n- Fork Connect item\n- Base item\n\n### Fixed\n\n- Base fix\n",
            },
        )
        run_git(self.fork_work, "add", "-A")
        run_git(self.fork_work, "commit", "-m", "fork changelog entry")
        run_git(self.fork_work, "push", "-u", "origin", "main")

    def reset_gh_state(self, **overrides: object) -> None:
        state: dict[str, object] = {
            "calls": [],
            "dispatches": [],
            "prs": [],
            "issues": [],
            "fail_pr_create": False,
            "fail_issue_create": False,
            "fail_workflow_run": False,
        }
        state.update(overrides)
        self.gh_state_path.write_text(json.dumps(state, indent=2), encoding="utf-8")

    def gh_state(self) -> dict[str, object]:
        return json.loads(self.gh_state_path.read_text(encoding="utf-8"))

    def commit_upstream(self, files: dict[str, str], msg: str) -> str:
        write_files(self.upstream_work, files)
        run_git(self.upstream_work, "add", "-A")
        run_git(self.upstream_work, "commit", "-m", msg)
        run_git(self.upstream_work, "push", "origin", "main")
        return run_git(self.upstream_work, "rev-parse", "HEAD")

    def fresh_clone(self, name: str, ref: str = "main") -> Path:
        dest = self.tmp / name
        subprocess.run(["git", "clone", str(self.origin_bare), str(dest)], check=True, capture_output=True)
        run_git(dest, "checkout", ref)
        return dest

    def run_prepare(self, clone: Path) -> tuple[int, dict[str, object], dict[str, str]]:
        report_path = self.tmp / f"report-{clone.name}.json"
        out_path = self.tmp / f"out-{clone.name}.txt"
        out_path.write_text("", encoding="utf-8")
        rc = sync.main(
            [
                "prepare",
                "--config",
                str(CONFIG_PATH),
                "--repo-dir",
                str(clone),
                "--report-out",
                str(report_path),
                "--github-output",
                str(out_path),
                "--upstream-url",
                str(self.upstream_bare),
                "--allow-file-protocol",
            ]
        )
        outputs: dict[str, str] = {}
        for line in out_path.read_text(encoding="utf-8").splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                outputs[k] = v
        return rc, json.loads(report_path.read_text(encoding="utf-8")), outputs

    def run_finalize(
        self,
        clone: Path,
        report_path: Path,
        *,
        verify_result: str = "success",
        dry_run: str = "false",
        force_pr: str = "false",
    ) -> tuple[int, str]:
        summary = self.tmp / f"summary-{clone.name}.md"
        summary.write_text("", encoding="utf-8")
        prev = os.environ.get("MOCK_GH_STATE")
        os.environ["MOCK_GH_STATE"] = str(self.gh_state_path)
        try:
            rc = sync.main(
                [
                    "finalize",
                    "--config",
                    str(CONFIG_PATH),
                    "--repo-dir",
                    str(clone),
                    "--report",
                    str(report_path),
                    "--verify-result",
                    verify_result,
                    "--dry-run",
                    dry_run,
                    "--force-pr",
                    force_pr,
                    "--run-url",
                    "https://github.com/fiveclankers/sonora/actions/runs/456",
                    "--summary-file",
                    str(summary),
                    "--upstream-url",
                    str(self.upstream_bare),
                    "--gh-bin",
                    str(self.gh_bin),
                    "--allow-file-protocol",
                ]
            )
        finally:
            if prev is None:
                os.environ.pop("MOCK_GH_STATE", None)
            else:
                os.environ["MOCK_GH_STATE"] = prev
        return rc, summary.read_text(encoding="utf-8")


class SonoraUpstreamSyncTests(unittest.TestCase):
    def test_review_link_when_github_disables_both_pr_and_issue_creation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            h = SonoraHarness(Path(td))
            h.reset_gh_state(fail_pr_create=True, fail_issue_create=True)
            h.commit_upstream({"scripts/rebuild.sh": "exit 0"}, "change build script")
            rc, _, out = h.run_prepare(h.fresh_clone("prep"))
            self.assertEqual(rc, 0)
            self.assertEqual(out["should_verify"], "false")
            fin = h.fresh_clone("fin", ref=out["base_sha"])
            code, summary = h.run_finalize(fin, Path(td) / "report-prep.json", verify_result="skipped")
            self.assertEqual(code, 1)
            self.assertIn("/compare/main...sync/upstream-main?expand=1", summary)
            self.assertEqual(run_git(h.origin_bare, "rev-parse", "refs/heads/main"), out["base_sha"])
            self.assertFalse(h.gh_state()["dispatches"])

    def test_do_not_close_unrelated_pr_with_same_branch_name(self) -> None:
        bot = {"login": "app/github-actions"}
        self.assertFalse(sync.owned_pull({"isCrossRepository": True, "author": bot}))
        self.assertFalse(sync.owned_pull({"isCrossRepository": False, "author": {"login": "alice"}}))
        self.assertTrue(sync.owned_pull({"isCrossRepository": False, "author": bot}))

    def test_live_repo_invariants_pass(self) -> None:
        rc = sync.main(["check-invariants", "--config", str(CONFIG_PATH), "--repo-dir", str(REPO_ROOT)])
        self.assertEqual(rc, 0)

    def test_clean_ui_update_with_nonconflicting_changelog_auto_merges_and_dispatches_release(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            h = SonoraHarness(Path(td))
            up_sha = h.commit_upstream(
                {
                    "crates/ui/src/shader.rs": "pub fn compile() { /* faster */ }\n",
                    "CHANGELOG.md": "# Changelog\n\n### Added\n\n- Base item\n\n### Fixed\n\n- Base fix\n- Faster shader\n",
                },
                "perf(ui): compile shaders early",
            )
            prep = h.fresh_clone("prep")
            rc, report, out = h.run_prepare(prep)
            self.assertEqual(rc, 0)
            self.assertEqual(out["merge_status"], "clean")
            self.assertEqual(out["sensitive"], "false")
            self.assertEqual(out["invariants_ok"], "true")
            self.assertEqual(out["should_verify"], "true")
            self.assertEqual(out["needs_release"], "true")

            fin = h.fresh_clone("fin", ref=out["base_sha"])
            frc, summary = h.run_finalize(fin, Path(td) / "report-prep.json", verify_result="success")
            self.assertEqual(frc, 0, summary)
            new_main = run_git(h.origin_bare, "rev-parse", "refs/heads/main")
            self.assertEqual(run_git(h.origin_bare, "rev-parse", f"{new_main}^2"), up_sha)
            self.assertEqual(len(h.gh_state()["dispatches"]), 1)
            self.assertIn("fork-release.yml", h.gh_state()["dispatches"][0])

    def test_docs_only_update_skips_release_dispatch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            h = SonoraHarness(Path(td))
            h.commit_upstream({"docs/PRIVACY.md": "# Privacy\nUpdated\n"}, "docs(privacy): clarify discord")
            prep = h.fresh_clone("prep")
            rc, _, out = h.run_prepare(prep)
            self.assertEqual(rc, 0)
            self.assertEqual(out["needs_release"], "false")
            fin = h.fresh_clone("fin", ref=out["base_sha"])
            frc, _ = h.run_finalize(fin, Path(td) / "report-prep.json", verify_result="success")
            self.assertEqual(frc, 0)
            self.assertEqual(h.gh_state()["dispatches"], [])

    def test_cargo_and_critical_connect_paths_require_manual_review(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            h = SonoraHarness(Path(td) / "dep")
            h.commit_upstream({"Cargo.lock": "# bumped gpui\n"}, "build: bump gpui")
            prep = h.fresh_clone("prep")
            rc, report, out = h.run_prepare(prep)
            self.assertEqual(rc, 0)
            self.assertEqual(out["sensitive"], "true")
            self.assertEqual(out["should_verify"], "false")
            self.assertTrue(any(f["path"] == "Cargo.lock" for f in report["sensitive_findings"]))

            h2 = SonoraHarness(Path(td) / "connect")
            h2.commit_upstream({"crates/views/src/root.rs": "BitChordConnectPanel\noverlays.mount(&self.bitchord_connect, window, cx)\n// tweak\n"}, "fix(views): root")
            prep2 = h2.fresh_clone("prep")
            rc2, report2, out2 = h2.run_prepare(prep2)
            self.assertEqual(rc2, 0)
            self.assertEqual(out2["sensitive"], "true")
            self.assertEqual(out2["should_verify"], "false")

    def test_updater_revert_triggers_invariant_failure(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            h = SonoraHarness(Path(td))
            h.commit_upstream(
                {
                    "crates/state/src/updates/mod.rs": (
                        'const RELEASES: &str = "https://api.github.com/repos/sonorahq/sonora/releases";\n'
                    )
                },
                "revert updater endpoint",
            )
            prep = h.fresh_clone("prep")
            rc, report, out = h.run_prepare(prep)
            self.assertEqual(rc, 0)
            self.assertEqual(out["invariants_ok"], "false")
            self.assertEqual(out["should_verify"], "false")
            self.assertTrue(any("fiveclankers/sonora" in msg for msg in report["invariant_failures"]))

    def test_race_condition_and_pr_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            h = SonoraHarness(Path(td) / "race")
            h.commit_upstream({"crates/ui/src/shader.rs": "pub fn compile() { /* v2 */ }\n"}, "perf(ui): v2")
            prep = h.fresh_clone("prep")
            rc, _, out = h.run_prepare(prep)
            self.assertEqual(rc, 0)

            racer = h.fresh_clone("racer")
            write_files(racer, {"docs/PRIVACY.md": "# Concurrent\n"})
            run_git(racer, "add", "-A")
            run_git(racer, "commit", "-m", "concurrent push")
            run_git(racer, "push", "origin", "main")
            racer_sha = run_git(racer, "rev-parse", "HEAD")

            fin = h.fresh_clone("fin", ref=out["base_sha"])
            frc, _ = h.run_finalize(fin, Path(td) / "race/report-prep.json", verify_result="success")
            self.assertEqual(frc, 1)
            self.assertEqual(run_git(h.origin_bare, "rev-parse", "refs/heads/main"), racer_sha)
            self.assertEqual(h.gh_state()["dispatches"], [])

            h2 = SonoraHarness(Path(td) / "fallback")
            h2.reset_gh_state(fail_pr_create=True)
            h2.commit_upstream({"Cargo.toml": '[workspace.dependencies]\nbitchord_connect = { path = "crates/bitchord_connect" }\n# bump\n'}, "bump")
            prep2 = h2.fresh_clone("prep")
            rc2, _, out2 = h2.run_prepare(prep2)
            self.assertEqual(rc2, 0)
            fin2 = h2.fresh_clone("fin", ref=out2["base_sha"])
            frc2, _ = h2.run_finalize(fin2, Path(td) / "fallback/report-prep.json", verify_result="skipped")
            self.assertEqual(frc2, 0)
            self.assertEqual(len(h2.gh_state()["issues"]), 1)
            self.assertIn("/compare/main...sync/upstream-main?expand=1", h2.gh_state()["issues"][0]["body"])

    def test_conflict_and_workflow_push_rejection_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            # Merge conflict routes to single review PR without committed conflict markers
            h = SonoraHarness(Path(td) / "conflict")
            forker = h.fresh_clone("forker")
            write_files(forker, {"crates/ui/src/shader.rs": "pub fn compile() { /* fork */ }\n"})
            run_git(forker, "add", "-A")
            run_git(forker, "commit", "-m", "fork shader tweak")
            run_git(forker, "push", "origin", "main")
            up_sha = h.commit_upstream({"crates/ui/src/shader.rs": "pub fn compile() { /* upstream */ }\n"}, "upstream shader tweak")

            prep = h.fresh_clone("prep")
            rc, report, out = h.run_prepare(prep)
            self.assertEqual(rc, 0)
            self.assertEqual(out["merge_status"], "conflict")
            self.assertEqual(out["should_verify"], "false")
            self.assertIn("crates/ui/src/shader.rs", report["conflict_files"])
            fin = h.fresh_clone("fin", ref=out["base_sha"])
            frc, _ = h.run_finalize(fin, Path(td) / "conflict/report-prep.json", verify_result="skipped")
            self.assertEqual(frc, 0)
            self.assertEqual(run_git(h.origin_bare, "rev-parse", "refs/heads/sync/upstream-main"), up_sha)
            self.assertEqual(len(h.gh_state()["prs"]), 1)

            # Workflow push rejection -> graceful fallback tracking issue
            h2 = SonoraHarness(Path(td) / "wf")
            hook = h2.origin_bare / "hooks/pre-receive"
            hook.write_text(
                "#!/bin/sh\n"
                "echo \"refusing to allow a GitHub App to create or update workflow '.github/workflows/release.yml' without 'workflows' permission\" >&2\n"
                "exit 1\n",
                encoding="utf-8",
            )
            hook.chmod(0o755)
            h2.commit_upstream({".github/workflows/release.yml": "name: release\n# edited\n"}, "ci: edit release.yml")
            prep2 = h2.fresh_clone("prep")
            rc2, _, out2 = h2.run_prepare(prep2)
            self.assertEqual(rc2, 0)
            self.assertEqual(out2["sensitive"], "true")
            fin2 = h2.fresh_clone("fin", ref=out2["base_sha"])
            frc2, _ = h2.run_finalize(fin2, Path(td) / "wf/report-prep.json", verify_result="skipped")
            self.assertEqual(frc2, 0)
            self.assertEqual(len(h2.gh_state()["issues"]), 1)
            self.assertIn("cannot push commits modifying `.github/workflows/**`", h2.gh_state()["issues"][0]["body"])


if __name__ == "__main__":
    unittest.main()
