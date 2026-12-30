"""Offline contract tests. No credentials, network calls or Git writes."""

import base64
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pull_request as policy

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = (ROOT / ".github/pull_request_template.md").read_text()
PATHS = ("Cargo.toml", "Cargo.lock", "README.md")


def body(impact="Patch", links="Closes #2"):
    return TEMPLATE.replace("Refs #N", links, 1).replace(f"[ ] {impact}", f"[x] {impact}")


def issue(number):
    return {
        "number": number,
        "state": "open",
        "repository_url": "repo",
        "labels": [{"name": "design-accepted"}],
    }


def apply(files, changes):
    return {
        **files,
        **{change["path"]: base64.b64decode(change["contents"]).decode() for change in changes},
    }


class MetadataTests(unittest.TestCase):
    def test_multiple_links_count_once_and_examples_do_not_count(self):
        examples = "<!-- Closes #5 -->\n~~~\nRefs #6\n~~~\n```md\nCloses #7\n```\n"
        text = examples + body("Minor", "Refs #2\nCloses #3\nCloses #2")
        numbers, impact = policy.metadata(text.replace("\n", "\r\n"))
        self.assertEqual((numbers, impact), ([2, 3], "Minor"))
        with patch.object(policy, "get", side_effect=[issue(2), issue(3)]) as get:
            policy.validate_issues(numbers, "repo", get)
            self.assertEqual([args[0] for args, _ in get.call_args_list], ["issues/2", "issues/3"])

    def test_invalid_metadata_is_not_hidden_by_valid_entries(self):
        for invalid in [
            body(links=""),
            body(links="<!-- Closes #2 -->"),
            body(links="Refs #N"),
            body(links="Refs #2\nCloses #0"),
            body(links="Refs #2\nRefs #3, #4"),
            body(links="Refs #2\nCloses other/repo#4"),
            body(links="Refs #2\n- Closes #4"),
            body(""),
            body().replace("[ ] Minor", "[X] Minor"),
            body().replace("[ ] Minor", "[x] Unknown"),
            body().replace("## Version impact", "## Verification"),
            body().replace("[x] Patch", "[ ] Patch") + "\n- [x] Patch",
        ]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                policy.metadata(invalid)

    def test_a_valid_issue_cannot_cover_a_bad_second_issue(self):
        for invalid in [
            {"pull_request": {}},
            {"state": "closed"},
            {"labels": []},
            {"repository_url": "elsewhere"},
            {"number": 4},
        ]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                issues = {"issues/2": issue(2), "issues/3": issue(3) | invalid}
                policy.validate_issues([2, 3], "repo", issues.__getitem__)


class VersionTests(unittest.TestCase):
    def test_absolute_targets(self):
        for impact, expected in [
            ("None", "0.2.0"),
            ("Patch", "0.2.1"),
            ("Minor", "0.3.0"),
            ("Major", "1.0.0"),
        ]:
            self.assertEqual(policy.target_version("0.2.0", impact), expected)
        self.assertEqual(policy.target_version("0.2.1", "Patch"), "0.2.2")

    def test_only_workspace_versions_and_the_badge_change(self):
        lock = "".join(
            f'[[package]]\nname = "{name}"\nversion = "0.2.0"\n' for name in sorted(policy.PACKAGES)
        )
        external = (
            '[[package]]\nname = "third-party"\nversion = "0.2.0"\nsource = "registry+test"\n'
        )
        manifest = '[workspace.package]\nversion = "0.2.0"\n[dependencies]\ntool = "0.2.0"\n'
        badge = (
            '<img src="https://img.shields.io/badge/version-0.2.0-2563eb" alt="Version 0.2.0" />'
        )
        example = '\nrev = "0123456"\nversion = "0.2.0"\n'
        files = {
            "Cargo.toml": manifest,
            "Cargo.lock": lock + external,
            "README.md": badge + example,
        }
        updated = apply(files, policy.versions(files, "0.2.1"))
        self.assertEqual(updated["Cargo.toml"], manifest.replace("0.2.0", "0.2.1", 1))
        self.assertEqual(updated["Cargo.lock"], lock.replace("0.2.0", "0.2.1") + external)
        self.assertEqual(updated["README.md"], badge.replace("0.2.0", "0.2.1") + example)
        self.assertEqual(policy.versions(updated, "0.2.1"), [])
        self.assertEqual(apply(updated, policy.versions(updated, "0.2.0")), files)
        for bad in [lock + lock, external]:
            with self.assertRaises(ValueError):
                policy.lockfile(bad, "0.2.1")
        with self.assertRaises(ValueError):
            policy.badge(badge + badge, "0.2.1")


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.pr = {
            "number": 8,
            "body": body(),
            "user": {"id": 1},
            "state": "open",
            "base": {"sha": "base", "ref": "main"},
            "head": {"sha": "head", "ref": "fix/errors", "repo": {"id": 10}},
        }
        self.event = {
            "action": "opened",
            "number": 8,
            "pull_request": copy.deepcopy(self.pr),
            "repository": {"url": "repo", "full_name": "owner/repo", "id": 10, "owner": {"id": 1}},
        }
        self.base = {path: (ROOT / path).read_text() for path in PATHS}
        self.head = dict(self.base)
        self.main = "base"
        self.behind = 0
        self.runs = []
        api = patch.object(policy, "get", self.get)
        api.start()
        self.addCleanup(api.stop)

    def get(self, path):
        if path == "pulls/8":
            return self.pr
        if path == "issues/2":
            return issue(2)
        if path == "git/ref/heads/main":
            return {"object": {"sha": self.main}}
        if path == "compare/base...head?per_page=1":
            return {"behind_by": self.behind}
        if path.startswith("git/trees/"):
            rev = path.split("/")[-1]
            return {
                "truncated": False,
                "tree": [
                    {"path": name, "mode": "100644", "sha": f"{rev}:{name}"} for name in PATHS
                ],
            }
        if path.startswith("git/blobs/"):
            rev, name = path.split("/")[-1].split(":")
            text = {"head": self.head, "base": self.base}[rev][name]
            return {"content": base64.b64encode(text.encode()).decode()}
        if path.startswith("actions/workflows/sdk-ci.yml/runs?"):
            return {"workflow_runs": self.runs}
        self.fail(f"Unexpected API request: {path}")

    def plan(self):
        return policy.plan(self.event, self.directory)

    def update(self):
        self.assertEqual(self.plan(), "update")
        policy.recheck(self.event, self.directory)
        payload = json.loads((self.directory / "version.json").read_text())
        commit = payload["variables"]["input"]
        self.assertEqual(commit["expectedHeadOid"], "head")
        self.assertEqual(
            commit["branch"], {"repositoryNameWithOwner": "owner/repo", "branchName": "fix/errors"}
        )
        changes = commit["fileChanges"]["additions"]
        self.assertEqual([entry["path"] for entry in changes], list(PATHS))
        self.head = apply(self.head, changes)

    def test_update_retrigger_reselect_and_undo(self):
        self.update()
        self.event["action"] = "synchronize"
        self.assertEqual(self.plan(), "build")
        self.event["action"] = "edited"
        self.pr["body"] = body("Minor")
        self.update()
        self.assertEqual(self.plan(), "build")
        self.pr["body"] = body("None")
        self.update()
        self.assertEqual(self.head, self.base)
        self.assertEqual(self.plan(), "build")

    def test_an_edit_can_only_reuse_a_success_on_both_current_parents(self):
        self.event["action"] = "edited"
        self.pr["body"] = body("None")
        self.assertEqual(self.plan(), "build")
        passed = {"head_sha": "head", "display_title": "PR #8 on base", "conclusion": "success"}
        self.runs = [
            passed | {"head_sha": "old"},
            passed | {"display_title": "PR #8 on old"},
            passed | {"conclusion": "failure"},
        ]
        self.assertEqual(self.plan(), "build")
        self.runs.append(passed)
        self.assertEqual(self.plan(), "reuse")
        self.pr["body"] = body("Patch")
        self.assertEqual(self.plan(), "update")

    def test_cannot_write_to_main_fork_or_another_authors_branch(self):
        for field, value in [("ref", "main"), ("repo", {"id": 11})]:
            with (
                patch.dict(self.pr["head"], {field: value}),
                patch.dict(self.event["pull_request"]["head"], {field: value}),
                self.assertRaises(ValueError),
            ):
                self.plan()
        self.pr["user"]["id"] = 9
        with self.assertRaises(ValueError):
            self.plan()
        self.assertFalse((self.directory / "version.json").exists())

    def test_stale_or_changed_inputs_block_the_write(self):
        self.assertEqual(self.plan(), "update")
        for record, field, value in [
            (self.pr["head"], "sha", "concurrent"),
            (self.pr["base"], "sha", "new"),
            (self.pr["head"], "ref", "renamed"),
            (self.pr, "body", body("Minor")),
            (self.pr, "state", "closed"),
        ]:
            with patch.dict(record, {field: value}), self.assertRaises(ValueError):
                policy.recheck(self.event, self.directory)
        self.main = "new"
        with self.assertRaises(ValueError):
            policy.recheck(self.event, self.directory)
        self.main = "base"
        self.behind = 1
        with self.assertRaises(ValueError):
            self.plan()
