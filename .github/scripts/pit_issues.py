"""Publish an explicit selection from one completed PIT attempt. Never run PIT."""

from collections import Counter
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sys
from urllib.request import Request, urlopen
import zipfile

from pit import DETECTED, MODULES, REPOSITORY, draft, finding_key, render


MAX_SIZE = 4 * 1024 * 1024
GATE = "Enforce the combined score"
MARKER = re.compile(r"<!-- pit-finding:v1:([0-9a-f]{64}) -->")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def integer(value, minimum=0):
    return type(value) is int and minimum <= value <= 2**63 - 1


class GitHub:
    def __init__(self, token):
        self.token = token

    def request(self, path, payload=None, *, archive=False):
        data = None if payload is None else json.dumps(payload).encode()
        request = Request(f"https://api.github.com/repos/{REPOSITORY}/{path}", data=data,
                          headers={"Accept": "application/vnd.github+json", "Content-Type": "application/json"})
        # GitHub redirects artifact downloads to a signed URL. Never forward the token.
        request.add_unredirected_header("Authorization", f"Bearer {self.token}")
        with urlopen(request, timeout=30) as response:
            if archive:
                return response.read(MAX_SIZE + 1)
            return json.load(response)

    def pages(self, path, field=None):
        separator = "&" if "?" in path else "?"
        page = 1
        while True:
            result = self.request(f"{path}{separator}per_page=100&page={page}")
            rows = result[field] if field else result
            yield from rows
            if len(rows) < 100:
                return
            page += 1


def unique_fields(pairs):
    fields = dict(pairs)
    require(len(fields) == len(pairs), "Duplicate JSON fields")
    return fields


def read_archive(api, run, attempt):
    name = f"pit-summary-{run['id']}-{attempt}"
    matches = [a for a in api.pages(f"actions/runs/{run['id']}/artifacts?name={name}", "artifacts")
               if a["name"] == name]
    require(len(matches) == 1, "Expected exactly one saved report for this attempt")
    artifact = matches[0]
    owner = artifact["workflow_run"]
    require(artifact["expired"] is False and integer(artifact["id"], 1)
            and owner["id"] == run["id"] and owner["repository_id"] == run["repository"]["id"]
            and owner["head_sha"] == run["head_sha"], "Expired or mismatched artifact")
    data = api.request(f"actions/artifacts/{artifact['id']}/zip", archive=True)
    require(len(data) <= MAX_SIZE and artifact["digest"] == "sha256:" + hashlib.sha256(data).hexdigest(),
            "Oversized artifact or digest mismatch")
    # No extraction, importing, or evaluation. Accept only the two expected files.
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        require(sorted(archive.namelist()) == ["report.json", "summary.md"]
                and all(entry.compress_type in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)
                        and 0 < entry.file_size <= MAX_SIZE for entry in archive.infolist()),
                "Incomplete or invalid PIT archive")
        report = json.loads(archive.read("report.json"), object_pairs_hook=unique_fields)
        return report, archive.read("summary.md").decode()


def validate_contents(report):
    """Account for every undetected mutation; never trust titles, URLs, keys or labels from a branch."""
    require(isinstance(report["modules"], list) and isinstance(report["findings"], list),
            "Invalid report format")
    modules = [item["module"] for item in report["modules"]]
    require(modules and modules == [m for m in MODULES if m in modules], "Invalid module selection")
    require(integer(report["threshold"]) and report["threshold"] <= 100, "Invalid threshold")
    if report["event"] == "schedule":
        require(report["branch"] == "main" and tuple(modules) == MODULES and report["threshold"] == 80,
                "Invalid scheduled PIT settings")
    missing = Counter()
    for item in report["modules"]:
        counts = item["counts"]
        require(set(item) == {"module", "tests", "seconds", "counts"}
                and integer(item["tests"], 1) and integer(item["seconds"])
                and set(counts) <= DETECTED.keys() and all(integer(v, 1) for v in counts.values())
                and sum(counts.values()) > counts.get("NO_COVERAGE", 0), "Incomplete module statistics")
        for status in ("SURVIVED", "NO_COVERAGE"):
            missing[item["module"], status] = counts.get(status, 0)

    keys = set()
    link_count = 0
    for i, f in enumerate(report["findings"], 1):
        require(set(f) == {"id", "module", "status", "class", "method", "mutator", "description",
                           "lines", "count"} and f["id"] == f"PIT-{i:02d}"
                and (f["module"], f["status"]) in missing, "Unexpected finding ID, module or status")
        for field in ("class", "mutator"):
            require(re.fullmatch(r"[A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)*", f[field], re.ASCII)
                    and len(f[field]) <= 512, "Invalid Java name")
        require(re.fullmatch(r"(?:[\w$]+|<init>|<clinit>)\([\w$/;\[]*\)[\w$/;\[]+", f["method"], re.ASCII)
                and len(f["method"]) <= 1024
                and re.fullmatch(r'[\w$ /:.,()<>;\[\]"-]{1,512}', f["description"], re.ASCII),
                "Invalid method or mutation description")
        lines = f["lines"]
        require(integer(f["count"], 1) and 0 < len(lines) <= f["count"]
                and all(integer(n, 1) for n in lines) and lines == sorted(set(lines)),
                "Invalid mutation count or lines")
        # Bound the expansion of repeated source paths before rendering any Markdown.
        link_count += len(lines)
        require(link_count <= 30000, "Too many source links")
        missing[f["module"], f["status"]] -= f["count"]
        keys.add(finding_key(f))
    require(not any(missing.values()) and len(keys) == len(report["findings"]),
            "Incomplete or duplicated findings")
    return modules


def verified_report(api, run_id, attempt):
    path = f"actions/runs/{run_id}"
    run = api.request(path)
    require(run["id"] == run_id and run["run_attempt"] == attempt
            and run["repository"]["full_name"] == run["head_repository"]["full_name"] == REPOSITORY
            and run["path"] == ".github/workflows/nightly-pit.yml"
            and run["event"] in ("workflow_dispatch", "schedule") and run["status"] == "completed"
            and run["conclusion"] in ("success", "failure") and re.fullmatch("[0-9a-f]{40}", run["head_sha"]),
            "Expected a completed run of 'PIT - 1. Run mutation tests'; for re-runs specify the latest ID/attempt")
    report, markdown = read_archive(api, run, attempt)
    expected = dict(version=1, repository=REPOSITORY, sha=run["head_sha"], branch=run["head_branch"],
                    event=run["event"], run_id=str(run_id), attempt=str(attempt))
    require(set(report) == expected.keys() | {"threshold", "modules", "findings"}
            and type(report["version"]) is int
            and all(report[k] == v for k, v in expected.items()), "Report does not match this run")
    modules = validate_contents(report)
    below, text = render(report)
    require(markdown == text + "\n", "Saved summary does not match the structured report")

    # The report is uploaded before the gate. Only that step may have failed.
    jobs = list(api.pages(f"{path}/attempts/{attempt}/jobs", "jobs"))
    conclusion = "failure" if below else "success"
    expected_jobs = {"validate": "success", "summary": conclusion,
                     **{f"pit ({m})": "success" for m in modules}}
    require(run["conclusion"] == conclusion and len(jobs) == len(expected_jobs)
            and {j["name"]: j["conclusion"] for j in jobs} == expected_jobs,
            "Incomplete matrix, technical failure or inconsistent score")
    steps = next(j for j in jobs if j["name"] == "summary")["steps"]
    require([s["conclusion"] for s in steps if s["name"] == GATE] == [conclusion]
            and all(s["conclusion"] == "success" for s in steps if s["name"] != GATE),
            "Summary did not complete cleanly")
    return report


def publish(api, reference, selection, output):
    match = re.fullmatch(r"([1-9][0-9]{0,18})(?:/([1-9][0-9]{0,8}))?", reference.strip())
    require(match, "Expected a run ID or ID/attempt")
    run_id, attempt = int(match[1]), int(match[2] or 1)
    ids = list(dict.fromkeys(part.strip() for part in selection.split(",")))
    require(all(re.fullmatch(r"PIT-[0-9]{2,}", item) for item in ids), "Expected IDs like PIT-01, PIT-03")
    report = verified_report(api, run_id, attempt)
    by_id = {f["id"]: f for f in report["findings"]}
    require(set(ids) <= by_id.keys(), "Unknown finding ID; check the selected report and attempt")
    plan = []
    for item in ids:
        finding = by_id[item]
        key = finding_key(finding)
        title, labels, body = draft(report, finding)
        body += f"\n\n<!-- pit-finding:v1:{key} -->"
        require(len(title) <= 256 and len(body) <= 65536, "Draft exceeds GitHub issue limits")
        plan.append((item, key, dict(title=title, labels=labels, body=body)))

    # Read every page before the first write. The issues endpoint also returns PRs.
    existing = {}
    for issue in api.pages("issues?state=all"):
        if "pull_request" not in issue:
            for key in MARKER.findall(issue["body"] or ""):
                existing[key] = issue["number"]
    latest = api.request(f"actions/runs/{run_id}")
    require(latest["run_attempt"] == attempt and latest["status"] == "completed",
            "Run changed during validation; review the new attempt")
    for item, key, payload in plan:
        if key in existing:
            action, number = "Existing", existing[key]
        else:
            action, number = "Created", api.request("issues", payload)["number"]
        print(f"- {item}: {action} [#{number}](https://github.com/{REPOSITORY}/issues/{number})",
              file=output, flush=True)


def main():
    env = os.environ
    require(env["GITHUB_REPOSITORY"] == REPOSITORY and env["GITHUB_REF"] == "refs/heads/main"
            and env["GITHUB_EVENT_NAME"] == "workflow_dispatch", "Publish manually from main only")
    with Path(env["GITHUB_STEP_SUMMARY"]).open("a") as output:
        publish(GitHub(env["GITHUB_TOKEN"]), env["PIT_RUN_ID"], env["PIT_FINDINGS"], output)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, OSError, zipfile.BadZipFile) as error:
        # Do not echo artifact text, signed URLs or API error bodies into runner commands.
        print(f"PIT: {error if type(error) is ValueError else type(error).__name__}", file=sys.stderr)
        sys.exit(1)
