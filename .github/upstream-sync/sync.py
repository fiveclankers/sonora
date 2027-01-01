#!/usr/bin/env python3
"""Upstream sync automation engine for fork repositories.

Runs in three privilege-separated phases:
  1. prepare     (contents: read, no secrets)
  2. reconstruct (unprivileged verify job, permissions: {}, no secrets)
  3. finalize    (contents/pull-requests/issues/actions: write; NEVER executes upstream code)
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from typing import Any

BOT_NAME = "github-actions[bot]"
BOT_EMAIL = "41898282+github-actions[bot]@users.noreply.github.com"
ISSUE_TRACKING_MARKER = "<!-- upstream-sync-tracking-issue -->"
STATE_MARKER_RE = re.compile(r"<!-- upstream-sync: ([^>]+) -->")


class SyncError(RuntimeError):
    """Raised on fatal or fail-closed sync errors."""


def glob_to_regex(pattern: str) -> re.Pattern[str]:
    """Convert a POSIX path glob (supporting *, ?, and **) to a compiled regex."""
    pattern = pattern.lstrip("/")
    i = 0
    n = len(pattern)
    parts: list[str] = ["^"]
    while i < n:
        ch = pattern[i]
        if ch == "*":
            if i + 1 < n and pattern[i + 1] == "*":
                # Handle **/, /**, or bare **
                if i + 2 < n and pattern[i + 2] == "/":
                    parts.append("(?:.*/)?")
                    i += 3
                elif i > 0 and pattern[i - 1] == "/":
                    # Preceding '/' was already appended; replace trailing '/' with optional subtree
                    if parts and parts[-1] == "/":
                        parts.pop()
                        parts.append("(?:/.*)?")
                    else:
                        parts.append(".*")
                    i += 2
                else:
                    parts.append(".*")
                    i += 2
            else:
                parts.append("[^/]*")
                i += 1
        elif ch == "?":
            parts.append("[^/]")
            i += 1
        else:
            parts.append(re.escape(ch))
            i += 1
    parts.append("$")
    return re.compile("".join(parts))


def match_any_glob(path: str, globs: list[str]) -> str | None:
    """Return the first matching glob pattern for a POSIX-relative path, or None."""
    norm = path.lstrip("/")
    for pattern in globs:
        if glob_to_regex(pattern).match(norm):
            return pattern
    return None


@dataclass
class GitRunner:
    repo_dir: Path
    allow_file_protocol: bool = False

    def cmd(self, *args: str, bot_identity: bool = False) -> list[str]:
        base = [
            "git",
            "-C",
            str(self.repo_dir),
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.autocrlf=false",
        ]
        if not self.allow_file_protocol:
            base.extend(["-c", "protocol.file.allow=never"])
        if bot_identity:
            base.extend(["-c", f"user.name={BOT_NAME}", "-c", f"user.email={BOT_EMAIL}"])
        base.extend(args)
        return base

    def run(
        self,
        *args: str,
        check: bool = True,
        bot_identity: bool = False,
        env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        run_env = os.environ.copy()
        if env:
            run_env.update(env)
        run_env.setdefault("GIT_TERMINAL_PROMPT", "0")
        proc = subprocess.run(
            self.cmd(*args, bot_identity=bot_identity),
            capture_output=True,
            text=True,
            env=run_env,
        )
        if check and proc.returncode != 0:
            raise SyncError(
                f"git {' '.join(args)} failed (exit {proc.returncode}): "
                f"{(proc.stderr or proc.stdout).strip()}"
            )
        return proc

    def output(self, *args: str) -> str:
        return self.run(*args).stdout.strip()


def load_config(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def write_github_output(path: Path | None, values: dict[str, str]) -> None:
    if path is None:
        return
    with path.open("a", encoding="utf-8") as fh:
        for key, value in values.items():
            if "\n" in value:
                raise SyncError(f"Multiline output not allowed for key {key}")
            fh.write(f"{key}={value}\n")


def parse_raw_diff(raw: str) -> list[dict[str, str]]:
    """Parse `git diff --raw -z --no-renames` output into structured entries."""
    if not raw:
        return []
    tokens = raw.split("\0")
    entries: list[dict[str, str]] = []
    i = 0
    while i < len(tokens):
        meta = tokens[i]
        if not meta:
            i += 1
            continue
        if not meta.startswith(":"):
            raise SyncError(f"Unexpected git diff --raw token: {meta!r}")
        if i + 1 >= len(tokens):
            break
        path = tokens[i + 1]
        parts = meta[1:].split()
        if len(parts) < 5:
            raise SyncError(f"Malformed git diff --raw header: {meta!r}")
        old_mode, new_mode, _old_oid, _new_oid, status = parts[:5]
        entries.append(
            {
                "path": path,
                "status": status[:1],
                "old_mode": old_mode,
                "new_mode": new_mode,
            }
        )
        i += 2
    return entries


def classify_changes(
    entries: list[dict[str, str]],
    config: dict[str, Any],
    fork_touched_files: set[str],
) -> list[dict[str, Any]]:
    """Classify changed files against sensitivity rules and fork overlap."""
    rules: dict[str, list[str]] = config.get("sensitive_globs", {})
    sensitive_exts: list[str] = [ext.lower() for ext in config.get("sensitive_extensions", [])]
    overlap_excludes: list[str] = config.get("overlap_exclude_globs", [])

    findings: list[dict[str, Any]] = []
    seen_paths: dict[str, dict[str, Any]] = {}

    for entry in entries:
        path = entry["path"]
        reasons: list[str] = []

        for category, globs in rules.items():
            matched = match_any_glob(path, globs)
            if matched is not None:
                reasons.append(f"{category} ({matched})")

        lower = path.lower()
        for ext in sensitive_exts:
            if lower.endswith(ext):
                reasons.append(f"script-extension ({ext})")
                break

        old_mode = entry["old_mode"]
        new_mode = entry["new_mode"]
        if "100755" in (old_mode, new_mode):
            reasons.append("executable-mode (100755)")
        if old_mode == "120000" or new_mode == "120000":
            reasons.append("symlink-mode (120000)")
        if old_mode == "160000" or new_mode == "160000":
            reasons.append("submodule-mode (160000)")

        if path in fork_touched_files and match_any_glob(path, overlap_excludes) is None:
            reasons.append("fork-overlap")

        if reasons:
            if path in seen_paths:
                existing = seen_paths[path]["reasons"]
                for reason in reasons:
                    if reason not in existing:
                        existing.append(reason)
            else:
                item = {"path": path, "status": entry["status"], "reasons": reasons}
                seen_paths[path] = item
                findings.append(item)

    findings.sort(key=lambda item: item["path"])
    return findings


def check_conflict_markers(git: GitRunner, base_sha: str, head_ref: str = "HEAD") -> list[str]:
    """Detect newly added git conflict marker lines in base_sha..head_ref."""
    diff = git.run("diff", "-U0", "--no-color", base_sha, head_ref).stdout
    violations: list[str] = []
    current_file = "<unknown>"
    marker_re = re.compile(r"^\+(<{7}|>{7}|\|{7})( |$)")
    for line in diff.splitlines():
        if line.startswith("+++ b/"):
            current_file = line[6:]
        elif line.startswith("+++ "):
            current_file = line[4:]
        elif marker_re.match(line):
            violations.append(f"Conflict marker detected in {current_file}: {line[1:40]}")
    return violations


def check_invariants(repo_dir: Path, config: dict[str, Any], git: GitRunner | None = None, base_sha: str | None = None) -> list[str]:
    """Run pure static fork invariant checks (branding, identity, updater, sync wiring)."""
    inv = config.get("invariants", {})
    failures: list[str] = []

    for rel in inv.get("required_files", []):
        if not (repo_dir / rel).is_file():
            failures.append(f"Missing required fork file: {rel}")

    forbidden_globs: list[str] = inv.get("forbidden_globs", [])
    if forbidden_globs:
        compiled = [(pat, glob_to_regex(pat)) for pat in forbidden_globs]
        if git is not None:
            tracked = [p for p in git.run("ls-files", "-z").stdout.split("\0") if p]
            candidate_paths = tracked
        else:
            candidate_paths = []
            skip_dirs = {".git", ".gradle", ".kotlin", "build", "target", "node_modules"}
            for root, dirs, files in os.walk(repo_dir):
                dirs[:] = [d for d in dirs if d not in skip_dirs]
                rel_root = Path(root).relative_to(repo_dir)
                for fname in files:
                    candidate_paths.append((rel_root / fname).as_posix())
        for rel_path in candidate_paths:
            for pat, regex in compiled:
                if regex.match(rel_path):
                    failures.append(f"Forbidden file present ({pat}): {rel_path}")

    for rule in inv.get("file_contains", []):
        rel = rule["path"]
        desc = rule.get("description", rel)
        target = repo_dir / rel
        if not target.is_file():
            failures.append(f"Invariant file missing ({desc}): {rel}")
            continue
        text = target.read_text(encoding="utf-8", errors="replace")
        for needle in rule.get("substrings", []):
            if needle not in text:
                failures.append(f"Invariant failed ({desc}): {rel} missing expected `{needle}`")

    for rule in inv.get("file_not_contains", []):
        rel = rule["path"]
        desc = rule.get("description", rel)
        target = repo_dir / rel
        if not target.is_file():
            continue
        text = target.read_text(encoding="utf-8", errors="replace")
        for needle in rule.get("substrings", []):
            if needle in text:
                failures.append(f"Invariant failed ({desc}): {rel} contains forbidden `{needle}`")

    app_name_rule = inv.get("android_app_name")
    if app_name_rule:
        expected_name = app_name_rule["expected"]
        default_path = app_name_rule.get("default_path", "app/src/main/res/values/strings.xml")
        res_dir = repo_dir / "app/src/main/res"
        found_default = False
        if res_dir.is_dir():
            for xml_path in sorted(res_dir.glob("values*/strings.xml")):
                rel = xml_path.relative_to(repo_dir).as_posix()
                try:
                    tree = ET.parse(xml_path)
                except ET.ParseError as exc:
                    failures.append(f"Invalid Android XML in {rel}: {exc}")
                    continue
                for elem in tree.getroot().findall("string"):
                    if elem.attrib.get("name") == "app_name":
                        val = (elem.text or "").strip()
                        if rel == default_path:
                            found_default = True
                        if val != expected_name:
                            failures.append(
                                f"Aria branding drift in {rel}: app_name={val!r} (expected {expected_name!r})"
                            )
        if not found_default:
            failures.append(f"Default app_name missing in {default_path}")

    if git is not None and base_sha is not None:
        failures.extend(check_conflict_markers(git, base_sha, "HEAD"))

    return failures


def fetch_upstream_commit(
    git: GitRunner,
    upstream_url: str,
    upstream_branch: str,
    expected_sha: str | None = None,
) -> str:
    """Fetch upstream branch or specific SHA safely."""
    remote_ref = f"refs/remotes/upstream/{upstream_branch}"
    if expected_sha:
        # Try direct SHA fetch first; fall back to fetching the upstream branch.
        direct = git.run("fetch", "--no-tags", "--quiet", upstream_url, expected_sha, check=False)
        if direct.returncode == 0:
            fetched = git.output("rev-parse", "FETCH_HEAD")
            if fetched == expected_sha:
                return fetched
        git.run("fetch", "--no-tags", "--quiet", upstream_url, f"refs/heads/{upstream_branch}:{remote_ref}")
        verify = git.run("cat-file", "-e", f"{expected_sha}^{{commit}}", check=False)
        if verify.returncode != 0:
            raise SyncError(f"Expected upstream commit {expected_sha} not found after fetching {upstream_branch}")
        return expected_sha

    git.run("fetch", "--no-tags", "--quiet", upstream_url, f"refs/heads/{upstream_branch}:{remote_ref}")
    return git.output("rev-parse", remote_ref)


def prepare_merge_commit(
    git: GitRunner,
    base_sha: str,
    upstream_sha: str,
    upstream_repo: str,
) -> tuple[bool, list[str], str | None]:
    """Attempt a clean no-ff merge of upstream_sha onto base_sha.

    Returns (clean, conflict_files, merge_tree).
    """
    current = git.output("rev-parse", "HEAD")
    if current != base_sha:
        raise SyncError(f"Expected HEAD at {base_sha}, got {current}")

    merge_proc = git.run(
        "merge",
        "--no-ff",
        "--no-commit",
        "--no-edit",
        upstream_sha,
        check=False,
        bot_identity=True,
    )
    if merge_proc.returncode != 0:
        unmerged_raw = git.run("diff", "--name-only", "--diff-filter=U", "-z", check=False).stdout
        conflicts = sorted(p for p in unmerged_raw.split("\0") if p)
        # Abort merge cleanly so the worktree is restored to base_sha.
        abort = git.run("merge", "--abort", check=False)
        if abort.returncode != 0:
            raise SyncError("Could not abort merge safely. Inspect this checkout before retrying.")
        if not conflicts:
            raise SyncError(
                f"git merge failed without unmerged paths: {(merge_proc.stderr or merge_proc.stdout).strip()}"
            )
        return False, conflicts, None

    short = upstream_sha[:10]
    msg = f"Merge {upstream_repo} main ({short})"
    git.run("commit", "--no-verify", "-m", msg, bot_identity=True)
    merge_tree = git.output("rev-parse", "HEAD^{tree}")
    return True, [], merge_tree


def cmd_prepare(args: argparse.Namespace) -> int:
    config = load_config(Path(args.config))
    repo_dir = Path(args.repo_dir).resolve()
    git = GitRunner(repo_dir, allow_file_protocol=args.allow_file_protocol)

    upstream_repo = config["upstream_repo"]
    upstream_branch = config.get("upstream_branch", "main")
    upstream_url = args.upstream_url or f"https://github.com/{upstream_repo}.git"

    base_sha = git.output("rev-parse", "HEAD")
    upstream_sha = fetch_upstream_commit(git, upstream_url, upstream_branch)

    ancestor = git.run("merge-base", "--is-ancestor", upstream_sha, base_sha, check=False)
    if ancestor.returncode == 0:
        report = {
            "repo": config["repo"],
            "upstream_repo": upstream_repo,
            "upstream_branch": upstream_branch,
            "up_to_date": True,
            "merge_status": "up_to_date",
            "base_sha": base_sha,
            "upstream_sha": upstream_sha,
            "merge_base": upstream_sha,
            "merge_tree": "",
            "commit_count": 0,
            "commits": [],
            "conflict_files": [],
            "sensitive": False,
            "sensitive_findings": [],
            "invariants_ok": True,
            "invariant_failures": [],
            "changed_files": [],
            "needs_release": False,
            "backend_changed": False,
            "should_verify": False,
        }
        Path(args.report_out).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        write_github_output(
            Path(args.github_output) if args.github_output else None,
            {
                "up_to_date": "true",
                "merge_status": "up_to_date",
                "should_verify": "false",
                "base_sha": base_sha,
                "upstream_sha": upstream_sha,
                "merge_tree": "",
                "sensitive": "false",
                "invariants_ok": "true",
                "needs_release": "false",
                "backend_changed": "false",
            },
        )
        return 0

    merge_base = git.output("merge-base", base_sha, upstream_sha)
    commit_count = int(git.output("rev-list", "--count", f"{base_sha}..{upstream_sha}"))
    commits_raw = git.output("log", "--format=%h %s", "--max-count=30", f"{base_sha}..{upstream_sha}")
    commits = [line for line in commits_raw.splitlines() if line.strip()]

    fork_touched_raw = git.run("diff", "--name-only", "-z", merge_base, base_sha).stdout
    fork_touched = {p for p in fork_touched_raw.split("\0") if p}

    upstream_raw = git.run("diff", "--raw", "-z", "--no-renames", merge_base, upstream_sha).stdout
    upstream_entries = parse_raw_diff(upstream_raw)

    clean, conflict_files, merge_tree = prepare_merge_commit(git, base_sha, upstream_sha, upstream_repo)

    if not clean:
        sensitive_findings = classify_changes(upstream_entries, config, fork_touched)
        changed_files = sorted({e["path"] for e in upstream_entries})
        report = {
            "repo": config["repo"],
            "upstream_repo": upstream_repo,
            "upstream_branch": upstream_branch,
            "up_to_date": False,
            "merge_status": "conflict",
            "base_sha": base_sha,
            "upstream_sha": upstream_sha,
            "merge_base": merge_base,
            "merge_tree": "",
            "commit_count": commit_count,
            "commits": commits,
            "conflict_files": conflict_files,
            "sensitive": bool(sensitive_findings),
            "sensitive_findings": sensitive_findings,
            "invariants_ok": True,
            "invariant_failures": [],
            "changed_files": changed_files,
            "needs_release": False,
            "backend_changed": False,
            "should_verify": False,
        }
    else:
        assert merge_tree is not None
        net_raw = git.run("diff", "--raw", "-z", "--no-renames", base_sha, "HEAD").stdout
        net_entries = parse_raw_diff(net_raw)
        # Classify both net changes on main and upstream's raw diff (defense in depth).
        sensitive_findings = classify_changes(net_entries + upstream_entries, config, fork_touched)
        invariant_failures = check_invariants(repo_dir, config, git=git, base_sha=base_sha)
        changed_files = sorted({e["path"] for e in net_entries})

        release_paths = config.get("release_paths", [])
        needs_release = any(match_any_glob(p, release_paths) is not None for p in changed_files)
        backend_changed = any(match_any_glob(p, ["backend/**"]) is not None for p in changed_files)

        sensitive = bool(sensitive_findings)
        invariants_ok = not invariant_failures
        should_verify = (not sensitive) and invariants_ok

        report = {
            "repo": config["repo"],
            "upstream_repo": upstream_repo,
            "upstream_branch": upstream_branch,
            "up_to_date": False,
            "merge_status": "clean",
            "base_sha": base_sha,
            "upstream_sha": upstream_sha,
            "merge_base": merge_base,
            "merge_tree": merge_tree,
            "commit_count": commit_count,
            "commits": commits,
            "conflict_files": [],
            "sensitive": sensitive,
            "sensitive_findings": sensitive_findings,
            "invariants_ok": invariants_ok,
            "invariant_failures": invariant_failures,
            "changed_files": changed_files,
            "needs_release": needs_release,
            "backend_changed": backend_changed,
            "should_verify": should_verify,
        }

    Path(args.report_out).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    write_github_output(
        Path(args.github_output) if args.github_output else None,
        {
            "up_to_date": "false",
            "merge_status": report["merge_status"],
            "should_verify": "true" if report["should_verify"] else "false",
            "base_sha": base_sha,
            "upstream_sha": upstream_sha,
            "merge_tree": report["merge_tree"],
            "sensitive": "true" if report["sensitive"] else "false",
            "invariants_ok": "true" if report["invariants_ok"] else "false",
            "needs_release": "true" if report["needs_release"] else "false",
            "backend_changed": "true" if report["backend_changed"] else "false",
        },
    )
    return 0


def cmd_reconstruct(args: argparse.Namespace) -> int:
    config = load_config(Path(args.config))
    repo_dir = Path(args.repo_dir).resolve()
    git = GitRunner(repo_dir, allow_file_protocol=args.allow_file_protocol)

    upstream_repo = config["upstream_repo"]
    upstream_branch = config.get("upstream_branch", "main")
    upstream_url = args.upstream_url or f"https://github.com/{upstream_repo}.git"

    base_sha = args.base_sha
    upstream_sha = args.upstream_sha
    expected_tree = args.expected_tree

    fetch_upstream_commit(git, upstream_url, upstream_branch, expected_sha=upstream_sha)
    clean, conflicts, merge_tree = prepare_merge_commit(git, base_sha, upstream_sha, upstream_repo)
    if not clean:
        raise SyncError(f"Reconstructed merge unexpectedly conflicted on: {', '.join(conflicts)}")
    if merge_tree != expected_tree:
        raise SyncError(
            f"Reconstructed merge tree mismatch: expected {expected_tree}, got {merge_tree}"
        )
    if git.output("rev-parse", "HEAD^1") != base_sha or git.output("rev-parse", "HEAD^2") != upstream_sha:
        raise SyncError("Reconstructed merge commit parents do not match (base_sha, upstream_sha)")

    if args.check_policy:
        merge_base = git.output("merge-base", base_sha, upstream_sha)
        fork_touched_raw = git.run("diff", "--name-only", "-z", merge_base, base_sha).stdout
        fork_touched = {p for p in fork_touched_raw.split("\0") if p}
        net_entries = parse_raw_diff(git.run("diff", "--raw", "-z", "--no-renames", base_sha, "HEAD").stdout)
        upstream_entries = parse_raw_diff(
            git.run("diff", "--raw", "-z", "--no-renames", merge_base, upstream_sha).stdout
        )
        sensitive_findings = classify_changes(net_entries + upstream_entries, config, fork_touched)
        if sensitive_findings:
            paths = ", ".join(item["path"] for item in sensitive_findings[:10])
            raise SyncError(f"Policy check failed: sensitive files detected ({paths})")
        invariant_failures = check_invariants(repo_dir, config, git=git, base_sha=base_sha)
        if invariant_failures:
            raise SyncError("Policy check failed: " + "; ".join(invariant_failures))

    return 0


def cmd_check_invariants(args: argparse.Namespace) -> int:
    config = load_config(Path(args.config))
    repo_dir = Path(args.repo_dir).resolve()
    failures = check_invariants(repo_dir, config)
    if failures:
        for failure in failures:
            print(f"FAIL: {failure}", file=sys.stderr)
        return 1
    print(f"OK: all fork invariants passed for {config['repo']}")
    return 0


class GhCli:
    def __init__(self, repo: str, gh_bin: str = "gh") -> None:
        self.repo = repo
        self.gh_bin = gh_bin

    def run(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [self.gh_bin, *args],
            capture_output=True,
            text=True,
            env=os.environ.copy(),
        )

    def json_cmd(self, *args: str) -> Any:
        proc = self.run(*args)
        if proc.returncode != 0:
            raise SyncError((proc.stderr or proc.stdout).strip())
        return json.loads(proc.stdout or "null")


def append_summary(summary_file: str | None, markdown: str) -> None:
    if not summary_file:
        print(markdown)
        return
    with Path(summary_file).open("a", encoding="utf-8") as fh:
        fh.write(markdown.rstrip() + "\n")


def compute_review_reasons(report: dict[str, Any], verify_result: str, force_pr: bool) -> list[str]:
    reasons: list[str] = []
    if report["merge_status"] == "conflict":
        reasons.append("merge-conflict")
    if report.get("sensitive"):
        reasons.append("sensitive-changes")
    if not report.get("invariants_ok", True):
        reasons.append("fork-invariants-failed")
    if report["merge_status"] == "clean" and report.get("should_verify") and verify_result != "success":
        reasons.append(f"verification-{verify_result}")
    if force_pr and not reasons:
        reasons.append("manual-force-pr")
    return reasons or ["manual-review-required"]


def render_review_body(
    config: dict[str, Any],
    report: dict[str, Any],
    reasons: list[str],
    verify_result: str,
    run_url: str,
    *,
    fallback_note: str | None = None,
    compare_url: str | None = None,
    include_issue_marker: bool = False,
) -> str:
    repo = config["repo"]
    upstream_repo = config["upstream_repo"]
    upstream_branch = config.get("upstream_branch", "main")
    review_branch = config.get("review_branch", "sync/upstream-main")
    base_sha = report["base_sha"]
    upstream_sha = report["upstream_sha"]
    merge_base = report["merge_base"]
    reason_key = ",".join(reasons)

    lines: list[str] = []
    if include_issue_marker:
        lines.append(ISSUE_TRACKING_MARKER)
    lines.append(
        f"<!-- upstream-sync: base={base_sha} upstream={upstream_sha} reason={reason_key} verify={verify_result} -->"
    )
    lines.append(f"## Upstream Sync Requires Manual Review (`{upstream_repo}@{upstream_sha[:10]}`)")
    lines.append("")
    lines.append(f"- **Reasons:** {', '.join(f'`{r}`' for r in reasons)}")
    lines.append(f"- **Fork base:** `{base_sha[:10]}`")
    lines.append(
        f"- **Upstream range:** [`{merge_base[:10]}..{upstream_sha[:10]}`]"
        f"(https://github.com/{upstream_repo}/compare/{merge_base}...{upstream_sha}) "
        f"({report['commit_count']} commit(s))"
    )
    lines.append(f"- **Verification status:** `{verify_result}`")
    if run_url:
        lines.append(f"- **Workflow run:** {run_url}")
    if compare_url:
        lines.append(f"- **Open PR directly:** {compare_url}")

    if fallback_note:
        lines.append("")
        lines.append(f"> [!WARNING]\n> {fallback_note}")

    if report.get("conflict_files"):
        lines.append("")
        lines.append("### Merge Conflicts")
        for path in report["conflict_files"][:40]:
            lines.append(f"- `{path}`")
        if len(report["conflict_files"]) > 40:
            lines.append(f"- ... and {len(report['conflict_files']) - 40} more")

    if report.get("invariant_failures"):
        lines.append("")
        lines.append("### Fork Invariant Failures")
        for failure in report["invariant_failures"][:40]:
            lines.append(f"- {failure}")

    if report.get("sensitive_findings"):
        lines.append("")
        lines.append("### Sensitive Changes Flagged for Review")
        for item in report["sensitive_findings"][:40]:
            joined = ", ".join(item["reasons"])
            lines.append(f"- `{item['path']}` ({item['status']}): {joined}")
        if len(report["sensitive_findings"]) > 40:
            lines.append(f"- ... and {len(report['sensitive_findings']) - 40} more")

    if report.get("commits"):
        lines.append("")
        lines.append("### Upstream Commits")
        for commit in report["commits"][:25]:
            lines.append(f"- `{commit}`")
        if report["commit_count"] > len(report["commits"][:25]):
            lines.append(f"- ... ({report['commit_count']} total commits)")

    lines.append("")
    lines.append("### Local Review / Resolution Commands")
    lines.append("```bash")
    lines.append(f"git fetch origin && git fetch upstream {upstream_branch}")
    lines.append(f"git switch -c review-{upstream_sha[:10]} origin/main")
    lines.append(f"git merge --no-ff {upstream_sha}")
    lines.append("```")
    lines.append("")
    lines.append(
        f"After merging to `main` in `{repo}`, push to `main` (or merge the PR) to trigger `fork-release.yml`."
    )
    return "\n".join(lines) + "\n"


def get_remote_ref_sha(git: GitRunner, ref: str) -> str | None:
    proc = git.run("ls-remote", "origin", ref, check=False)
    if proc.returncode != 0:
        raise SyncError(f"git ls-remote origin {ref} failed: {(proc.stderr or proc.stdout).strip()}")
    for line in proc.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[1] == ref:
            return parts[0]
    return None


def review_branch_is_bot_or_upstream_owned(
    git: GitRunner,
    review_ref: str,
    upstream_sha: str,
) -> tuple[bool, str | None]:
    """Return (safe_to_update, old_sha). Never clobber human commits on the review branch."""
    old_sha = get_remote_ref_sha(git, review_ref)
    if old_sha is None:
        return True, None
    git.run("fetch", "--no-tags", "--quiet", "origin", f"{review_ref}:refs/remotes/origin/__sync_review")
    # Safe if the branch tip is an ancestor of (or equal to) upstream_sha (pushed during a conflict run)
    if git.run("merge-base", "--is-ancestor", old_sha, upstream_sha, check=False).returncode == 0:
        return True, old_sha
    # Safe if the tip commit was committed by our bot
    committer_email = git.output("show", "-s", "--format=%ce", old_sha)
    if committer_email.lower() == BOT_EMAIL.lower():
        return True, old_sha
    return False, old_sha


def is_workflow_permission_push_error(stderr: str) -> bool:
    lower = stderr.lower()
    return (
        "workflows" in lower
        and ("permission" in lower or "refusing to allow" in lower)
    ) or (".github/workflows" in lower and "refusing to allow" in lower)


def extract_state_marker(body: str | None) -> str | None:
    if not body:
        return None
    match = STATE_MARKER_RE.search(body)
    return match.group(0) if match else None


def find_open_tracking_issue(gh: GhCli) -> dict[str, Any] | None:
    proc = gh.run(
        "issue",
        "list",
        "--repo",
        gh.repo,
        "--state",
        "open",
        "--author",
        BOT_NAME,
        "--limit",
        "50",
        "--json",
        "number,url,body",
    )
    if proc.returncode != 0:
        return None
    try:
        issues = json.loads(proc.stdout or "[]")
    except json.JSONDecodeError:
        return None
    for issue in issues:
        if ISSUE_TRACKING_MARKER in (issue.get("body") or ""):
            return issue
    return None


def upsert_fallback_issue(
    gh: GhCli,
    title: str,
    body: str,
) -> tuple[bool, str]:
    """Create or update a single tracking issue. Returns (ok, url_or_error)."""
    new_marker = extract_state_marker(body)
    existing = find_open_tracking_issue(gh)
    if existing is not None:
        if new_marker and extract_state_marker(existing.get("body")) == new_marker:
            return True, f"{existing['url']} (unchanged)"
        edit = gh.run(
            "issue",
            "edit",
            str(existing["number"]),
            "--repo",
            gh.repo,
            "--title",
            title,
            "--body",
            body,
        )
        if edit.returncode == 0:
            return True, existing["url"]
        return False, (edit.stderr or edit.stdout).strip()

    create = gh.run(
        "issue",
        "create",
        "--repo",
        gh.repo,
        "--title",
        title,
        "--body",
        body,
    )
    if create.returncode == 0:
        return True, create.stdout.strip()
    return False, (create.stderr or create.stdout).strip()


def owned_pull(pr: dict[str, Any]) -> bool:
    """Never edit a contributor's PR with a matching branch name."""
    return (pr.get("isCrossRepository") is False and
            (pr.get("author") or {}).get("login") in {BOT_NAME, "app/github-actions"})


def close_stale_review_items(
    git: GitRunner,
    gh: GhCli,
    config: dict[str, Any],
    upstream_sha: str,
) -> list[str]:
    notes: list[str] = []
    review_branch = config.get("review_branch", "sync/upstream-main")
    target_branch = config.get("target_branch", "main")
    review_ref = f"refs/heads/{review_branch}"

    pr_list = gh.run(
        "pr",
        "list",
        "--repo",
        gh.repo,
        "--head",
        review_branch,
        "--base",
        target_branch,
        "--state",
        "open",
        "--json",
        "number,url,isCrossRepository,author",
    )
    if pr_list.returncode == 0:
        try:
            prs = json.loads(pr_list.stdout or "[]")
        except json.JSONDecodeError:
            prs = []
        for pr in prs:
            if not owned_pull(pr):
                continue
            close = gh.run(
                "pr",
                "close",
                str(pr["number"]),
                "--repo",
                gh.repo,
                "--comment",
                f"Superseded: `{target_branch}` now includes upstream `{upstream_sha[:10]}`.",
            )
            if close.returncode == 0:
                notes.append(f"Closed stale review PR #{pr['number']}")

    safe_to_delete, old_sha = review_branch_is_bot_or_upstream_owned(git, review_ref, upstream_sha)
    if old_sha is not None and safe_to_delete:
        delete = git.run(
            "push",
            "origin",
            f"--force-with-lease={review_ref}:{old_sha}",
            f":{review_ref}",
            check=False,
        )
        if delete.returncode == 0:
            notes.append(f"Deleted stale bot branch `{review_branch}`")

    issue = find_open_tracking_issue(gh)
    if issue is not None:
        close_issue = gh.run(
            "issue",
            "close",
            str(issue["number"]),
            "--repo",
            gh.repo,
            "--comment",
            f"Resolved: `{target_branch}` now includes upstream `{upstream_sha[:10]}`.",
        )
        if close_issue.returncode == 0:
            notes.append(f"Closed stale tracking issue #{issue['number']}")

    return notes


def cmd_finalize(args: argparse.Namespace) -> int:
    config = load_config(Path(args.config))
    repo_dir = Path(args.repo_dir).resolve()
    git = GitRunner(repo_dir, allow_file_protocol=args.allow_file_protocol)
    gh = GhCli(config["repo"], gh_bin=args.gh_bin or os.environ.get("GH_BIN", "gh"))

    report = json.loads(Path(args.report).read_text(encoding="utf-8"))
    dry_run = args.dry_run.lower() == "true"
    force_pr = args.force_pr.lower() == "true"
    verify_result = args.verify_result

    if git.output("rev-parse", "HEAD") != report["base_sha"]:
        raise SyncError("Finalize checkout does not match the prepared fork revision")

    if report.get("up_to_date"):
        append_summary(
            args.summary_file,
            f"### Upstream Sync: Already up to date\n\n`{config['repo']}` already includes `{config['upstream_repo']}@{report['upstream_sha'][:10]}`.",
        )
        return 0

    # Cross-check artifact integrity against workflow outputs when provided.
    if args.expected_base_sha and report["base_sha"] != args.expected_base_sha:
        raise SyncError("Report base_sha does not match prepare output")
    if args.expected_upstream_sha and report["upstream_sha"] != args.expected_upstream_sha:
        raise SyncError("Report upstream_sha does not match prepare output")
    if args.expected_merge_tree is not None and report["merge_tree"] != args.expected_merge_tree:
        raise SyncError("Report merge_tree does not match prepare output")

    base_sha = report["base_sha"]
    upstream_sha = report["upstream_sha"]
    target_branch = config.get("target_branch", "main")
    target_ref = f"refs/heads/{target_branch}"
    review_branch = config.get("review_branch", "sync/upstream-main")
    review_ref = f"refs/heads/{review_branch}"
    upstream_repo = config["upstream_repo"]
    upstream_branch = config.get("upstream_branch", "main")
    upstream_url = args.upstream_url or f"https://github.com/{upstream_repo}.git"

    can_auto_merge = (
        report["merge_status"] == "clean"
        and report.get("should_verify") is True
        and not report.get("sensitive", True)
        and bool(report.get("invariants_ok", False))
        and verify_result == "success"
        and not force_pr
    )

    if dry_run:
        decision = "AUTO-MERGE to main" if can_auto_merge else "MANUAL REVIEW PR"
        reasons = compute_review_reasons(report, verify_result, force_pr) if not can_auto_merge else []
        release_note = (
            f"Would dispatch `{config['release_workflow']}`"
            if (can_auto_merge and report.get("needs_release"))
            else "Would not dispatch release workflow"
        )
        lines = [
            f"### Upstream Sync (Dry Run): {decision}",
            "",
            f"- **Upstream:** `{upstream_repo}@{upstream_sha[:10]}` ({report['commit_count']} commit(s))",
            f"- **Fork base:** `{base_sha[:10]}`",
            f"- **Merge status:** `{report['merge_status']}`",
            f"- **Sensitive:** `{report.get('sensitive')}` | **Invariants OK:** `{report.get('invariants_ok')}` | **Verify:** `{verify_result}`",
            f"- **Release:** {release_note}",
        ]
        if reasons:
            lines.append(f"- **Review reasons:** {', '.join(f'`{r}`' for r in reasons)}")
        append_summary(args.summary_file, "\n".join(lines))
        return 0

    # Fetch exact upstream commit without executing any upstream code.
    fetch_upstream_commit(git, upstream_url, upstream_branch, expected_sha=upstream_sha)

    if not can_auto_merge and get_remote_ref_sha(git, target_ref) != base_sha:
        raise SyncError("Main changed during verification. Retry with the new revision.")

    if can_auto_merge:
        # Fail closed if main moved since prepare ran.
        live_main = get_remote_ref_sha(git, target_ref)
        if live_main != base_sha:
            append_summary(
                args.summary_file,
                f"### Upstream Sync: Aborted on Concurrent Push (Fail-Closed)\n\n"
                f"`{target_branch}` moved from `{base_sha[:10]}` to `{(live_main or 'missing')[:10]}` during sync. "
                f"Refusing to push; next run will start from the new `{target_branch}`.",
            )
            print(
                f"::warning::Aborted auto-merge because {target_branch} moved from {base_sha} to {live_main}",
                file=sys.stderr,
            )
            return 1

        # Reconstruct exact merge and re-verify tree + policy before pushing.
        clean, conflicts, merge_tree = prepare_merge_commit(git, base_sha, upstream_sha, upstream_repo)
        if not clean or merge_tree != report["merge_tree"]:
            raise SyncError(
                f"Finalize merge reconstruction mismatch (clean={clean}, conflicts={conflicts}, tree={merge_tree})"
            )
        if git.output("rev-parse", "HEAD^1") != base_sha or git.output("rev-parse", "HEAD^2") != upstream_sha:
            raise SyncError("Finalize merge parents mismatch")

        # Defense-in-depth static policy re-check from trusted script copy.
        merge_base = git.output("merge-base", base_sha, upstream_sha)
        fork_touched = {
            p for p in git.run("diff", "--name-only", "-z", merge_base, base_sha).stdout.split("\0") if p
        }
        net_entries = parse_raw_diff(git.run("diff", "--raw", "-z", "--no-renames", base_sha, "HEAD").stdout)
        upstream_entries = parse_raw_diff(
            git.run("diff", "--raw", "-z", "--no-renames", merge_base, upstream_sha).stdout
        )
        if classify_changes(net_entries + upstream_entries, config, fork_touched):
            raise SyncError("Defense-in-depth check rejected auto-merge: sensitive changes detected")
        invariants_now = check_invariants(repo_dir, config, git=git, base_sha=base_sha)
        if invariants_now:
            raise SyncError("Defense-in-depth check rejected auto-merge: " + "; ".join(invariants_now))

        # Non-force push to main: server atomically rejects races.
        push = git.run("push", "origin", f"HEAD:{target_ref}", check=False)
        if push.returncode != 0:
            err = (push.stderr or push.stdout).strip()
            append_summary(
                args.summary_file,
                f"### Upstream Sync: Push to `{target_branch}` Rejected (Fail-Closed)\n\n"
                f"Non-force push failed (likely concurrent commit or branch protection):\n```\n{err}\n```",
            )
            print(f"::warning::Non-force push to {target_branch} failed: {err}", file=sys.stderr)
            return 1

        pushed_sha = git.output("rev-parse", "HEAD")

        # Explicitly dispatch fork-release.yml when release-relevant files changed.
        release_status = "Skipped (no release-relevant paths changed)"
        if report.get("needs_release"):
            wf = config["release_workflow"]
            dispatch = gh.run(
                "workflow",
                "run",
                wf,
                "--repo",
                config["repo"],
                "--ref",
                target_branch,
                "-f",
                "publish_release=true",
            )
            if dispatch.returncode != 0:
                err = (dispatch.stderr or dispatch.stdout).strip()
                append_summary(
                    args.summary_file,
                    f"### Upstream Sync: Merged to `{target_branch}`, Release Dispatch Failed\n\n"
                    f"- Merged `{upstream_repo}@{upstream_sha[:10]}` as `{pushed_sha[:10]}`\n"
                    f"- Failed to dispatch `{wf}`: `{err}`",
                )
                print(f"::error::Merged to {target_branch} ({pushed_sha}) but failed to dispatch {wf}: {err}", file=sys.stderr)
                return 1
            release_status = f"Dispatched `{wf}` on `{target_branch}` (`publish_release=true`)"

        cleanup_notes = close_stale_review_items(git, gh, config, upstream_sha)
        lines = [
            f"### Upstream Sync: Auto-Merged to `{target_branch}`",
            "",
            f"- **Upstream:** `{upstream_repo}@{upstream_sha[:10]}` ({report['commit_count']} commit(s))",
            f"- **Merge commit:** `{pushed_sha[:10]}`",
            f"- **Release:** {release_status}",
        ]
        for note in cleanup_notes:
            lines.append(f"- **Cleanup:** {note}")
        append_summary(args.summary_file, "\n".join(lines))
        return 0

    # --- Manual review path ---
    reasons = compute_review_reasons(report, verify_result, force_pr)
    title = f"chore(sync): review upstream main ({upstream_sha[:10]})"

    safe_to_update, old_review_sha = review_branch_is_bot_or_upstream_owned(git, review_ref, upstream_sha)
    branch_pushed = False
    push_fallback_note: str | None = None

    if not safe_to_update:
        push_fallback_note = (
            f"Branch `{review_branch}` contains manual commits (`{(old_review_sha or '')[:10]}`); "
            "refusing to overwrite human work. Rebase/merge upstream manually on that branch."
        )
    else:
        if report["merge_status"] == "clean":
            clean, conflicts, merge_tree = prepare_merge_commit(git, base_sha, upstream_sha, upstream_repo)
            if not clean or merge_tree != report["merge_tree"]:
                raise SyncError(f"Review merge reconstruction mismatch (clean={clean}, conflicts={conflicts})")
            commit_to_push = git.output("rev-parse", "HEAD")
            already_same = (
                old_review_sha is not None
                and git.output("rev-parse", f"{old_review_sha}^{{tree}}") == merge_tree
                and git.run("rev-parse", f"{old_review_sha}^1", check=False).stdout.strip() == base_sha
                and git.run("rev-parse", f"{old_review_sha}^2", check=False).stdout.strip() == upstream_sha
            )
        else:
            commit_to_push = upstream_sha
            already_same = old_review_sha == upstream_sha

        if already_same:
            branch_pushed = True
        else:
            push_args = ["push", "origin"]
            push_args.append(f"--force-with-lease={review_ref}:{old_review_sha or ''}")
            push_args.append(f"{commit_to_push}:{review_ref}")
            push = git.run(*push_args, check=False)
            if push.returncode == 0:
                branch_pushed = True
            else:
                err = (push.stderr or push.stdout).strip()
                if is_workflow_permission_push_error(err):
                    push_fallback_note = (
                        "GitHub's default `GITHUB_TOKEN` cannot push commits modifying `.github/workflows/**`. "
                        "Use the local commands below to merge and push this upstream update manually."
                    )
                else:
                    raise SyncError(f"Failed to push review branch {review_branch}: {err}")

    compare_url = (
        f"https://github.com/{config['repo']}/compare/{target_branch}...{review_branch}?expand=1"
        if branch_pushed
        else f"https://github.com/{config['repo']}/compare/{target_branch}...{upstream_repo.split('/')[0]}:{upstream_branch}?expand=1"
    )

    if branch_pushed and push_fallback_note is None:
        pr_body = render_review_body(
            config,
            report,
            reasons,
            verify_result,
            args.run_url or "",
            compare_url=compare_url,
            include_issue_marker=False,
        )
        new_marker = extract_state_marker(pr_body)
        existing_prs_proc = gh.run(
            "pr",
            "list",
            "--repo",
            config["repo"],
            "--head",
            review_branch,
            "--base",
            target_branch,
            "--state",
            "open",
            "--json",
            "number,url,body,isCrossRepository,author",
        )
        existing_pr: dict[str, Any] | None = None
        if existing_prs_proc.returncode == 0:
            prs = json.loads(existing_prs_proc.stdout or "[]")
            existing_pr = next((pr for pr in prs if owned_pull(pr)), None)

        pr_ok = False
        pr_result = ""
        if existing_pr is not None:
            if new_marker and extract_state_marker(existing_pr.get("body")) == new_marker:
                pr_ok = True
                pr_result = f"{existing_pr['url']} (unchanged)"
            else:
                edit = gh.run(
                    "pr",
                    "edit",
                    str(existing_pr["number"]),
                    "--repo",
                    config["repo"],
                    "--title",
                    title,
                    "--body",
                    pr_body,
                )
                if edit.returncode == 0:
                    pr_ok = True
                    pr_result = existing_pr["url"]
                else:
                    pr_result = (edit.stderr or edit.stdout).strip()
        else:
            create = gh.run(
                "pr",
                "create",
                "--repo",
                config["repo"],
                "--base",
                target_branch,
                "--head",
                review_branch,
                "--title",
                title,
                "--body",
                pr_body,
            )
            if create.returncode == 0:
                pr_ok = True
                pr_result = create.stdout.strip()
            else:
                pr_result = (create.stderr or create.stdout).strip()

        if pr_ok:
            # Close any old fallback tracking issue now that the PR exists.
            stale_issue = find_open_tracking_issue(gh)
            if stale_issue is not None:
                gh.run(
                    "issue",
                    "close",
                    str(stale_issue["number"]),
                    "--repo",
                    config["repo"],
                    "--comment",
                    f"Tracking moved to review PR: {pr_result}",
                )
            append_summary(
                args.summary_file,
                f"### Upstream Sync: Routed to Manual Review PR\n\n"
                f"- **PR:** {pr_result}\n"
                f"- **Reasons:** {', '.join(f'`{r}`' for r in reasons)}\n"
                f"- **Upstream:** `{upstream_repo}@{upstream_sha[:10]}`",
            )
            return 0

        push_fallback_note = (
            f"Could not create/update PR via `GITHUB_TOKEN` (`{pr_result}`). "
            "Open the review using the comparison link above."
        )

    # Actionable fallback: single updatable tracking issue (or loud step summary + non-zero if issues disabled).
    issue_body = render_review_body(
        config,
        report,
        reasons,
        verify_result,
        args.run_url or "",
        fallback_note=push_fallback_note,
        compare_url=compare_url,
        include_issue_marker=True,
    )
    issue_ok, issue_result = upsert_fallback_issue(gh, title, issue_body)
    if issue_ok:
        append_summary(
            args.summary_file,
            f"### Upstream Sync: Routed to Fallback Tracking Issue\n\n"
            f"- **Issue:** {issue_result}\n"
            f"- **Reasons:** {', '.join(f'`{r}`' for r in reasons)}\n"
            + (f"- **Direct PR link:** {compare_url}\n" if compare_url else "")
            + (f"- **Note:** {push_fallback_note}\n" if push_fallback_note else ""),
        )
        print(f"::warning::Upstream sync requires manual review (fallback issue: {issue_result})", file=sys.stderr)
        return 0

    append_summary(
        args.summary_file,
        issue_body + f"\n> [!CAUTION]\n> Fallback issue creation also failed: `{issue_result}`\n",
    )
    print(
        f"::error::Upstream sync requires manual review; PR and issue fallback both failed ({issue_result}). "
        + (f"Compare URL: {compare_url}" if compare_url else "Merge locally from upstream."),
        file=sys.stderr,
    )
    return 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Upstream sync automation engine")
    sub = parser.add_subparsers(dest="command", required=True)

    p_prep = sub.add_parser("prepare", help="Fetch upstream, attempt merge, classify, check invariants")
    p_prep.add_argument("--config", required=True)
    p_prep.add_argument("--repo-dir", required=True)
    p_prep.add_argument("--report-out", required=True)
    p_prep.add_argument("--github-output")
    p_prep.add_argument("--upstream-url")
    p_prep.add_argument("--allow-file-protocol", action="store_true")

    p_rec = sub.add_parser("reconstruct", help="Reconstruct exact merge commit and verify tree hash")
    p_rec.add_argument("--config", required=True)
    p_rec.add_argument("--repo-dir", required=True)
    p_rec.add_argument("--base-sha", required=True)
    p_rec.add_argument("--upstream-sha", required=True)
    p_rec.add_argument("--expected-tree", required=True)
    p_rec.add_argument("--upstream-url")
    p_rec.add_argument("--check-policy", action="store_true")
    p_rec.add_argument("--allow-file-protocol", action="store_true")

    p_inv = sub.add_parser("check-invariants", help="Run static fork invariants on a working tree")
    p_inv.add_argument("--config", required=True)
    p_inv.add_argument("--repo-dir", required=True)

    p_fin = sub.add_parser("finalize", help="Push safe verified merge or route to manual review PR/fallback")
    p_fin.add_argument("--config", required=True)
    p_fin.add_argument("--repo-dir", required=True)
    p_fin.add_argument("--report", required=True)
    p_fin.add_argument("--verify-result", required=True)
    p_fin.add_argument("--dry-run", default="false")
    p_fin.add_argument("--force-pr", default="false")
    p_fin.add_argument("--run-url", default="")
    p_fin.add_argument("--summary-file")
    p_fin.add_argument("--upstream-url")
    p_fin.add_argument("--gh-bin")
    p_fin.add_argument("--expected-base-sha")
    p_fin.add_argument("--expected-upstream-sha")
    p_fin.add_argument("--expected-merge-tree")
    p_fin.add_argument("--allow-file-protocol", action="store_true")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "prepare":
            return cmd_prepare(args)
        if args.command == "reconstruct":
            return cmd_reconstruct(args)
        if args.command == "check-invariants":
            return cmd_check_invariants(args)
        if args.command == "finalize":
            return cmd_finalize(args)
        raise SyncError(f"Unknown command: {args.command}")
    except SyncError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
