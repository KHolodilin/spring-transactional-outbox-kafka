import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from pit import MODULES, REPOSITORY, Run, draft, finding_key, render, summarize
from pit_issues import GitHub, main, publish


def example():
    return dict(version=1, repository=REPOSITORY, branch="feature", event="workflow_dispatch",
                run_id="123", attempt="1", sha="a" * 40, threshold=80,
                modules=[dict(module=m, tests=1, seconds=1, counts={"KILLED": 4, "SURVIVED": 1})
                         for m in MODULES],
                findings=[{"id": f"PIT-{i:02d}", "module": m, "class": "org.Example",
                           "method": "tick()V", "mutator": "org.Mutator", "status": "SURVIVED",
                           "description": "changed conditional boundary", "lines": [10], "count": 1}
                          for i, m in enumerate(MODULES, 1)])


class FakeGitHub(GitHub):
    """Exercise the real pagination, ZIP reader and publication plan without a token or network."""

    def __init__(self, report, markdown=None):
        self.issues = []
        self.posts = []
        self.reads = 0
        self.rerun = False
        below, text = render(report)
        result = "failure" if below else "success"
        attempt = int(report["attempt"])
        repo = {"full_name": REPOSITORY, "id": 42}
        self.run = dict(id=123, run_attempt=attempt, path=".github/workflows/nightly-pit.yml",
                        head_sha=report["sha"], head_branch=report["branch"], repository=repo,
                        head_repository=repo, status="completed", conclusion=result, event=report["event"])
        self.jobs = [dict(name="validate", conclusion="success"),
                     dict(name="summary", conclusion=result, steps=[
                         dict(name="Check selected reports", conclusion="success"),
                         dict(name="Enforce the combined score", conclusion=result)])]
        self.jobs.extend(dict(name=f"pit ({item['module']})", conclusion="success")
                         for item in report["modules"])
        self.artifact = dict(id=456, name=f"pit-summary-123-{attempt}", expired=False,
                             workflow_run=dict(id=123, repository_id=42, head_sha=report["sha"]))
        self.artifacts = [self.artifact]
        self.pack({"report.json": json.dumps(report), "summary.md": markdown or text + "\n"})

    def pack(self, files):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
            for path, contents in files.items():
                archive.writestr(path, contents)
        self.data = buffer.getvalue()
        self.artifact["digest"] = "sha256:" + hashlib.sha256(self.data).hexdigest()

    def request(self, path, payload=None, *, archive=False):
        attempt = self.run["run_attempt"]
        if payload is not None:
            if path != "issues":
                raise AssertionError(path)
            self.posts.append(payload)
            issue = dict(payload, number=1000 + len(self.posts))
            self.issues.append(issue)
            return issue
        if path == "actions/runs/123":
            self.reads += 1
            if self.rerun and self.reads > 1:
                return dict(self.run, run_attempt=attempt + 1)
            return self.run
        if path == f"actions/runs/123/artifacts?name=pit-summary-123-{attempt}&per_page=100&page=1":
            return {"artifacts": self.artifacts}
        if path == "actions/artifacts/456/zip" and archive:
            return self.data
        if path == f"actions/runs/123/attempts/{attempt}/jobs?per_page=100&page=1":
            return {"jobs": self.jobs}
        if path.startswith("issues?state=all&per_page=100&page="):
            start = (int(path.split("=")[-1]) - 1) * 100
            return self.issues[start:start + 100]
        raise AssertionError(path)


class PublishTest(unittest.TestCase):
    expected_labels = ["testing", "spring-boot", "help wanted", "up-for-grabs"]
    reactive_labels = [*expected_labels, "spring-boot reactive"]

    def reject(self, api, reference="123", selection="PIT-01"):
        with self.assertRaises(ValueError):
            publish(api, reference, selection, io.StringIO())
        self.assertEqual(api.posts, [])

    def test_report_and_publication_share_test_template(self):
        report = example()
        report["findings"][0].update(status="NO_COVERAGE", lines=[10, 15], count=2)
        report["modules"][0]["counts"] = {"KILLED": 8, "NO_COVERAGE": 2}
        api = FakeGitHub(report)
        publish(api, "123", "PIT-01,PIT-02", io.StringIO())
        markdown = render(report)[1]
        for finding, issue in zip(report["findings"][:2], api.posts, strict=True):
            module = finding["module"]
            marker = f"\n\n<!-- pit-finding:v1:{finding_key(finding)} -->"
            self.assertTrue(issue["body"].endswith(marker))
            body = issue["body"].removesuffix(marker)
            self.assertIn(body, markdown)
            for section in ("Problem statement", "Proposed solution", "Acceptance criteria", "Verification"):
                self.assertIn(f"#### {section}", body)
            self.assertIn("Test the exact boundary", body)
            self.assertIn(f"-pl {module} -am clean install -DskipITs", body)
            self.assertIn(f"-pl {module} -Ppitest", body)
            self.assertIn("test org.pitest:pitest-maven:mutationCoverage", body)
            self.assertIn(f"{module}/target/pit-reports/index.html", body)
            self.assertNotIn("gh workflow run", body)
        self.assertIn("No test reached", api.posts[0]["body"])
        self.assertNotIn("still passed", api.posts[0]["body"])
        self.assertIn("Example.java#L15", api.posts[0]["body"])
        self.assertIn("still passed", api.posts[1]["body"])
        self.reject(FakeGitHub(report, markdown.replace("Test the exact boundary", "Skip the boundary", 1) + "\n"))

    def test_checks_follow_mutation_evidence(self):
        report = example()
        for description, expected in (
                ("removed call to java/util/Map::putAll", "observable effect of `Map.putAll()`"),
                ("negated conditional", "condition true and false"),
                ("replaced boolean return with true for org/Example::tick", "differs from `true`"),
                ("Replaced integer subtraction with addition", "two operations give different results"),
                ("other change", "distinguishes the original code")):
            with self.subTest(description=description):
                finding = dict(report["findings"][0], description=description)
                self.assertIn(expected, draft(report, finding)[2])

    def test_lambda_in_constructor_title(self):
        report = example()
        finding = dict(report["findings"][0], method="lambda$new$0()V")
        self.assertTrue(draft(report, finding)[0].endswith("Check the boundary in Example constructor"))

    def test_saved_report_checks_source_labels_and_commands(self):
        report = example()
        markdown = render(report)[1] + "\n"
        url = f"https://github.com/{REPOSITORY}/actions/workflows/create-pit-issues.yml"
        self.assertIn(f"[PIT - 2. Create issues]({url})", markdown)
        self.assertIn("<summary>Branch, run_id, findings</summary>", markdown)
        self.assertRegex(markdown.split("## Create issues by module", 1)[1],
                         r"\noutbox-events-contract\n\n```cmd\n")
        api = FakeGitHub(report, markdown)
        publish(api, "123", "PIT-01, PIT-07, PIT-08", io.StringIO())
        self.assertEqual([post["labels"] for post in api.posts],
                         [self.expected_labels, self.reactive_labels, self.expected_labels])
        for post in api.posts:
            self.assertIn(post["body"].partition("\n\n<!-- pit-finding:")[0], markdown)
        labels = "Suggested labels: `testing`, `spring-boot`, `help wanted`, `up-for-grabs`"
        for before, after in ((url, url + ".other"), (labels, labels + ", `ci`"),
                              (labels, "Suggested labels: `testing`"),
                              ('--ref "main"', '--ref "other"')):
            with self.subTest(after=after):
                self.assertIn(before, markdown)
                self.reject(FakeGitHub(report, markdown.replace(before, after, 1)))

    def test_trim_deduplicate_check_closed_and_open_issues_and_ignore_prs(self):
        report = example()
        api = FakeGitHub(report)
        markers = [f"<!-- pit-finding:v1:{finding_key(f)} -->" for f in report["findings"]]
        api.issues = [dict(body=None)] * 100 + [dict(number=2, state="closed", body=markers[0]),
                                               dict(number=3, pull_request={}, body=markers[2])]
        output = io.StringIO()
        for _ in range(2):
            publish(api, " 123 ", " PIT-01, PIT-03 , PIT-03, PIT-06 ", output)
        self.assertEqual(len(api.posts), 2)
        self.assertIn("Transactional Outbox Pattern - [Test]: Check the boundary in Example.tick()", api.posts[0]["title"])
        self.assertIn("/order-service-reactive/src/main/java/org/Example.java#L10", api.posts[0]["body"])
        self.assertIn("/actions/runs/123/attempts/1", api.posts[0]["body"])
        self.assertEqual(api.posts[0]["labels"], self.reactive_labels)
        self.assertEqual(api.posts[1]["labels"], self.expected_labels)
        self.assertEqual(output.getvalue().count("Created"), 2)
        self.assertEqual(output.getvalue().count("Existing"), 4)
        for number in (2, 1001, 1002):
            self.assertIn(f"/issues/{number})", output.getvalue())
        finding = report["findings"][0]
        self.assertEqual(finding_key(finding), finding_key(dict(finding, id="PIT-12", lines=[999])))

    def test_all_inputs_checked_before_any_post(self):
        for selection in ("", "*", "all", "PIT-01,PIT-09", "PIT-01,", "PIT-01,,PIT-02",
                          "PIT-01, PIT-1", "PIT-01, PIT-002", "PIT-01, PIT-02\n@someone"):
            self.reject(FakeGitHub(example()), selection=selection)
        for reference in ("", "123;echo", "../123", "123/0", "123/2", "123.0", "123/1/2"):
            self.reject(FakeGitHub(example()), reference)
        report = example()
        report["findings"][2]["method"] = "x" * 300 + "()V"
        self.reject(FakeGitHub(report), selection="PIT-01,PIT-03")

    def test_threshold_only_failure_and_attempt_binding(self):
        report = dict(example(), event="schedule", branch="main", attempt="2")
        report["modules"][0]["counts"]["KILLED"] = 1
        api = FakeGitHub(report)
        self.reject(api)
        publish(api, "123/2", "PIT-01", io.StringIO())
        self.assertEqual(len(api.posts), 1)
        api = FakeGitHub(report)
        api.jobs[1]["steps"][0]["conclusion"] = "failure"
        self.reject(api, "123/2")
        api = FakeGitHub(report)
        api.jobs[2]["conclusion"] = "failure"
        self.reject(api, "123/2")
        api = FakeGitHub(report)
        api.rerun = True
        self.reject(api, "123/2")

    def test_wrong_origin_incomplete_or_tampered_archive(self):
        for key, value in (("id", 321), ("event", "pull_request"), ("head_sha", "b" * 40),
                           ("path", ".github/workflows/ci.yml"), ("status", "in_progress"),
                           ("conclusion", "cancelled"), ("head_repository", {"full_name": "other/repo"})):
            api = FakeGitHub(example())
            api.run[key] = value
            self.reject(api)
        for key, value in (("digest", "bad"), ("expired", True), ("name", "pit-summary-123-2")):
            api = FakeGitHub(example())
            api.artifact[key] = value
            self.reject(api)
        api = FakeGitHub(example())
        api.artifact["workflow_run"]["id"] = 999
        self.reject(api)
        api = FakeGitHub(example())
        api.artifacts *= 2
        self.reject(api)
        api = FakeGitHub(example())
        api.jobs.pop()
        self.reject(api)
        self.reject(FakeGitHub(example(), "wrong summary"))
        for files in ({"summary.md": "technical failure"},
                      {"report.json": "{}", "summary.md": "a", "../pit.py": "bad"},
                      {"report.json": '{"id":1,"id":2}', "summary.md": "a"}):
            api = FakeGitHub(example())
            api.pack(files)
            self.reject(api)

    def test_untrusted_data_even_in_unselected_findings(self):
        for key, value in (("repository", "other/repo"), ("run_id", "999"), ("attempt", "2"),
                           ("threshold", 101), ("version", 2)):
            self.reject(FakeGitHub(dict(example(), **{key: value})))
        for key, value in (("id", "PIT-01"), ("status", "KILLED"), ("class", "../bad"),
                           ("method", "x()\n::warning::"), ("description", "` @someone"),
                           ("lines", [-1]), ("count", 2), ("labels", ["bug"]), ("body", "bad")):
            report = example()
            report["findings"][-1][key] = value
            self.reject(FakeGitHub(report))
        report = example()
        report["findings"].pop()
        self.reject(FakeGitHub(report))
        report["modules"].pop()
        self.reject(FakeGitHub(dict(report, event="schedule", branch="main")))

    def test_only_manual_main_in_this_repository(self):
        for key, value in (("GITHUB_REF", "refs/heads/feature"), ("GITHUB_EVENT_NAME", "schedule"),
                           ("GITHUB_REPOSITORY", "other/repo")):
            env = dict(GITHUB_REF="refs/heads/main", GITHUB_EVENT_NAME="workflow_dispatch",
                       GITHUB_REPOSITORY=REPOSITORY)
            env[key] = value
            with patch.dict(os.environ, env, clear=True), self.assertRaises(ValueError):
                main()

    @unittest.skipUnless(os.environ.get("PIT_LOCAL_RESULTS"), "set PIT_LOCAL_RESULTS to a local PIT directory")
    def test_real_reports(self):
        # Replay local XML/HTML/logs through both workflows, changing only the local run ID.
        local = Path(os.environ["PIT_LOCAL_RESULTS"])
        for modules, event, branch, threshold in ((MODULES, "schedule", "main", 80),
                                                   (MODULES[1:2], "workflow_dispatch", "feature", 100)):
            with tempfile.TemporaryDirectory() as temp:
                results = Path(temp)
                for module in modules:
                    source = local / f"pit-local-1-{module}"
                    metadata = json.loads((source / "run.json").read_text())
                    run = Run(metadata["sha"], "123", "1")
                    folder = results / run.artifact(module)
                    shutil.copytree(source, folder)
                    (folder / "run.json").write_text(json.dumps(dict(metadata, run_id="123")))
                code, text = summarize(run, results, event, branch, threshold, "success", modules)
                self.assertIn(code, (0, 1), text)
                self.assertIn(f"{len(modules)}/8", text)
                report = json.loads((results / "report.json").read_text())
                api = FakeGitHub(report, text + "\n")
                selected = [f["id"] for f in report["findings"][:3:2]]
                if not selected:
                    self.reject(api)
                    continue
                for _ in range(2):
                    publish(api, "123", ", ".join(selected), io.StringIO())
                self.assertEqual(len(api.posts), len(selected))
