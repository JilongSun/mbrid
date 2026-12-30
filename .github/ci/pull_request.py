"""Read PR metadata and Git blobs; prepare, but never send, a version mutation."""

import base64
import json
import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

PACKAGES = {"mbrid", "mbrid-bridge", "mbrid-server", "mbrid-cli"}
VERSION = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def visible_lines(body):
    fence = None
    for line in re.sub(r"<!--[\s\S]*?(?:-->|$)", "", body).splitlines():
        block = re.match(r"^ {0,3}(`{3,}|~{3,})(.*)$", line)
        if block:
            marker, suffix = block.groups()
            if not fence:
                fence = marker
            elif marker.startswith(fence) and not suffix.strip():
                fence = None
        elif not fence:
            yield line.rstrip()


def metadata(body):
    issues = set()
    choices = []
    in_version = False
    for line in visible_lines(body or ""):
        if re.match(r"^ {0,3}(?:[-*+]\s+)?(?:Refs|Closes)\b", line, re.I):
            link = re.fullmatch(r" {0,3}(?:Refs|Closes)[ \t]+#([1-9][0-9]{0,15})", line)
            require(link, "Put each issue on its own line: Refs #N or Closes #N.")
            issues.add(int(link[1]))
        if re.match(r"^ {0,3}#{1,6}\s", line):
            in_version = line.strip() == "## Version impact"
        elif in_version and re.match(r"^\s*[-*+]\s*\[", line):
            box = re.fullmatch(r" {0,3}- \[([ xX])\] (None|Patch|Minor|Major)", line)
            require(box, "Use the version checkboxes from the pull request template.")
            if box[1] != " ":
                choices.append(box[2])
    require(issues, "Add at least one standalone Refs #N or Closes #N line.")
    require(len(choices) == 1, "Select exactly one version impact for the entire PR.")
    return sorted(issues), choices[0]


def validate_issues(numbers, repository_url, get):
    for number in numbers:
        issue = get(f"issues/{number}")
        require(
            issue["repository_url"] == repository_url and issue["number"] == number,
            f"#{number} is not an issue in this repository.",
        )
        require("pull_request" not in issue, f"#{number} is a pull request, not an issue.")
        require(issue["state"] == "open", f"Issue #{number} is not open.")
        require(
            any(label["name"] == "design-accepted" for label in issue["labels"]),
            f"Issue #{number} needs the design-accepted label.",
        )


def target_version(base, impact):
    require(re.fullmatch(VERSION, base), "Expected a numeric workspace version on main.")
    major, minor, patch = map(int, base.split("."))
    return {
        "None": base,
        "Patch": f"{major}.{minor}.{patch + 1}",
        "Minor": f"{major}.{minor + 1}.0",
        "Major": f"{major + 1}.0.0",
    }[impact]


def replace_one(text, pattern, replacement):
    updated, count = re.subn(pattern, replacement, text, flags=re.MULTILINE)
    require(count == 1, "Expected exactly one matching version field or badge.")
    return updated


def set_version(section, version):
    return replace_one(
        section, rf'^(version\s*=\s*"){VERSION}(".*)$', lambda m: m[1] + version + m[2]
    )


def manifest(text, version):
    parts = re.split(r"(?m)(?=^\[)", text)
    for i, section in enumerate(parts):
        if section.startswith("[workspace.package]"):
            parts[i] = set_version(section, version)
    updated = "".join(parts)
    expected = tomllib.loads(text)
    expected["workspace"]["package"]["version"] = version
    require(tomllib.loads(updated) == expected, "Unexpected workspace manifest layout.")
    return updated


def lockfile(text, version):
    # Preserve formatting, external packages and all PR dependency changes.
    expected = tomllib.loads(text)
    preamble, *sections = re.split(r"(?m)(?=^\[\[package\]\])", text)
    seen = set()
    for i, (package, section) in enumerate(zip(expected["package"], sections, strict=True)):
        name = package["name"]
        if name in PACKAGES and "source" not in package:
            require(name not in seen, "Duplicate workspace package in Cargo.lock.")
            seen.add(name)
            package["version"] = version
            sections[i] = set_version(section, version)
    require(seen == PACKAGES, "Missing workspace package in Cargo.lock.")
    updated = preamble + "".join(sections)
    require(tomllib.loads(updated) == expected, "Unexpected lockfile changes.")
    return updated


def badge(text, version):
    return replace_one(
        text,
        rf'(<img src="https://img\.shields\.io/badge/version-){VERSION}(-2563eb" alt="Version ){VERSION}"',
        lambda m: m[1] + version + m[2] + version + '"',
    )


def versions(files, version):
    changes = []
    for path, edit in [("Cargo.toml", manifest), ("Cargo.lock", lockfile), ("README.md", badge)]:
        updated = edit(files[path], version)
        if updated != files[path]:
            changes.append({"path": path, "contents": base64.b64encode(updated.encode()).decode()})
    return changes


def get(path):
    endpoint = f"repos/{os.environ['GITHUB_REPOSITORY']}/{path}"
    return json.loads(subprocess.check_output(["gh", "api", endpoint]))


def read_files(sha, paths):
    # Read only regular files at the reviewed revision. Never follow a PR symlink.
    tree = get(f"git/trees/{sha}")
    require(not tree["truncated"], "Incomplete Git tree.")
    entries = {entry["path"]: entry for entry in tree["tree"]}
    files = {}
    for path in paths:
        entry = entries.get(path)
        require(entry and entry["mode"] == "100644", f"Expected a regular file at {path}.")
        blob = get(f"git/blobs/{entry['sha']}")
        files[path] = base64.b64decode(blob["content"]).decode()
    return files


def current(event):
    pr = get(f"pulls/{event['number']}")
    require(pr["state"] == "open" and pr["base"]["ref"] == "main", "Expected an open PR to main.")
    for side in ("base", "head"):
        for key in ("sha", "ref"):
            require(
                pr[side][key] == event["pull_request"][side][key],
                "PR revision changed. Use the checks on the latest revision.",
            )
    require(
        get("git/ref/heads/main")["object"]["sha"] == pr["base"]["sha"],
        "The base changed. Update the PR branch from main.",
    )
    numbers, impact = metadata(pr["body"])
    validate_issues(numbers, event["repository"]["url"], get)
    return pr, impact


def trusted_branch(pr, repo):
    head = pr["head"]
    return (
        head["repo"]["id"] == repo["id"]
        and head["ref"] != "main"
        and pr["user"]["id"] == repo["owner"]["id"]
    )


def already_verified(pr):
    # A run's head_sha is the PR head, not the test merge. Match the base too.
    head = pr["head"]["sha"]
    title = f"PR #{pr['number']} on {pr['base']['sha']}"
    runs = get(
        f"actions/workflows/sdk-ci.yml/runs?event=pull_request&head_sha={head}&status=success"
    )
    return any(
        run["head_sha"] == head and run["display_title"] == title and run["conclusion"] == "success"
        for run in runs["workflow_runs"]
    )


def plan(event, directory):
    pr, impact = current(event)
    base, head = pr["base"]["sha"], pr["head"]["sha"]
    comparison = get(f"compare/{base}...{head}?per_page=1")
    require(comparison["behind_by"] == 0, "Update the PR branch from main before versioning.")
    base_manifest = read_files(base, ["Cargo.toml"])["Cargo.toml"]
    target = target_version(tomllib.loads(base_manifest)["workspace"]["package"]["version"], impact)
    changes = versions(read_files(head, ["Cargo.toml", "Cargo.lock", "README.md"]), target)
    print(f"Version impact: {impact}. Target SDK version: {target}.")
    if not changes:
        if event["action"] == "edited" and already_verified(pr):
            return "reuse"
        return "build"

    require(
        trusted_branch(pr, event["repository"]),
        "Automatic updates require an owner-controlled branch in this repository.",
    )
    payload = {
        "query": """mutation($input: CreateCommitOnBranchInput!) {
            createCommitOnBranch(input: $input) { commit { oid } }
        }""",
        "variables": {
            "input": {
                "branch": {
                    "repositoryNameWithOwner": event["repository"]["full_name"],
                    "branchName": pr["head"]["ref"],
                },
                "expectedHeadOid": head,
                "message": {"headline": f"Set the SDK version to {target}"},
                "fileChanges": {"additions": changes},
            }
        },
    }
    (directory / "version.json").write_text(json.dumps(payload))
    (directory / "impact").write_text(impact)
    return "update"


def recheck(event, directory):
    # Re-read mutable PR data after token creation. GitHub compares the head
    # atomically again when applying the mutation.
    pr, impact = current(event)
    require(trusted_branch(pr, event["repository"]), "The PR branch is no longer trusted.")
    require(
        impact == (directory / "impact").read_text(),
        "Version impact changed. Check the latest run.",
    )


if __name__ == "__main__":
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    directory = Path(os.environ["RUNNER_TEMP"])
    try:
        if sys.argv[1:] == ["recheck"]:
            recheck(event, directory)
        elif sys.argv[1:] == ["plan"]:
            mode = plan(event, directory)
            with open(os.environ["GITHUB_OUTPUT"], "a") as output:
                print(f"sdk={mode}", file=output)
        else:
            sys.exit("Expected plan or recheck.")
    except ValueError as error:
        sys.exit(str(error))
