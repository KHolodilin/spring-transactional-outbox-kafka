from fnmatch import fnmatchcase
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from pit import MODULES, RESULTS, STEP_SUMMARY_LIMIT, Run, selected_modules, step_summary, summarize, threshold


class SettingsTest(unittest.TestCase):
    def test_dispatch_matrix_output_and_schedule_override(self):
        with tempfile.TemporaryDirectory() as temp:
            event = Path(temp, "event.json")
            inputs = {m: str(m == MODULES[1]).lower() for m in MODULES}
            event.write_text(json.dumps({"inputs": dict(inputs, threshold="0")}))
            for trigger, modules, minimum in (("workflow_dispatch", [MODULES[1]], "0"),
                                               ("schedule", list(MODULES), "80")):
                output = Path(temp, trigger)
                env = dict(os.environ, GITHUB_EVENT_PATH=str(event), GITHUB_OUTPUT=str(output),
                           GITHUB_EVENT_NAME=trigger, GITHUB_REF="refs/heads/main")
                subprocess.run([sys.executable, "-B", Path(__file__).with_name("pit.py"), "validate"],
                               env=env, check=True)
                settings = dict(line.split("=", 1) for line in output.read_text().splitlines())
                self.assertEqual(settings["threshold"], minimum)
                self.assertEqual(json.loads(settings["modules"]), modules)

    def test_checkboxes(self):
        event = "workflow_dispatch"
        none = dict.fromkeys(MODULES, "false")
        self.assertEqual(selected_modules(event, {}), MODULES)
        self.assertEqual(selected_modules("schedule", none), MODULES)
        for module in MODULES:
            self.assertEqual(selected_modules(event, {**none, module: "true"}), (module,))
        self.assertEqual(selected_modules(event, {MODULES[0]: False}), MODULES[1:])
        for value in ("false", False, "yes", "", 1, None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                selected_modules(event, {**none, MODULES[0]: value})

    def test_run_scoped_threshold(self):
        def manual(inputs):
            return threshold("workflow_dispatch", "refs/heads/feature", inputs)

        for n in (0, 1, 75, 80, 99, 100):
            self.assertEqual(manual({"threshold": str(n)}), n)
        self.assertEqual(manual({"threshold": 0}), 0)
        self.assertEqual(manual({}), 80)
        self.assertEqual(threshold("schedule", "refs/heads/main", {"threshold": 0}), 80)
        for value in (-1, 80.5, 101, "x", "", " 80", "1e2", None, False):
            with self.subTest(value=value), self.assertRaises(ValueError):
                manual({"threshold": value})

    def test_reject_other_refs_and_events(self):
        for event, ref in (("schedule", "refs/heads/other"), ("workflow_dispatch", "refs/tags/v1"),
                           ("push", "refs/heads/main")):
            with self.assertRaises(ValueError):
                threshold(event, ref, {})


class ReportTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(temp.name)
        self.run_id = Run("a" * 40, "123", "2")
        self.results = Path("reports")
        self.folders = [self.results / self.run_id.artifact(m) for m in MODULES]
        for i, module in enumerate(MODULES):
            for kind, name in (("main", "Example"), ("test", "ExampleTest")):
                path = Path(module, "src", kind, "java/org", name + ".java")
                path.parent.mkdir(parents=True)
                path.write_text(f"class {name} {{}}\n")
            # 80 of 100 detected: 59/72 in the first module and 3/4 in each of the other 7.
            self.fixture(i, 59 if i == 0 else 3, 72 if i == 0 else 4)

    def fixture(self, i, killed, total, *, uncovered=0, timeouts=0):
        folder = self.folders[i]
        (folder / "pit-reports").mkdir(parents=True, exist_ok=True)
        (folder / "pit-reports/index.html").write_text("PIT")
        survived = total - killed - uncovered - timeouts
        counts = {"KILLED": killed, "SURVIVED": survived, "NO_COVERAGE": uncovered,
                  "TIMED_OUT": timeouts}
        entries = []
        for status, n in counts.items():
            detected = "true" if status in ("KILLED", "TIMED_OUT") else "false"
            runs = 0 if status == "NO_COVERAGE" else 1
            for _ in range(n):
                entries.append(
                    f'<mutation status="{status}" detected="{detected}" numberOfTestsRun="{runs}">'
                    '<sourceFile>Example.java</sourceFile><mutatedClass>org.Example</mutatedClass>'
                    '<mutatedMethod>call</mutatedMethod><methodDescription>()V</methodDescription>'
                    '<lineNumber>1</lineNumber><mutator>org.Mutator</mutator>'
                    f'<indexes><index>{10000*i+len(entries)}</index></indexes>'
                    '<description>removed call</description></mutation>')
        self.write_xml(i, '<mutations partial="true">' + "".join(entries) + "</mutations>")
        (folder / "pit.log").write_text(
            "[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 1 -- in org.ExampleTest\n"
            "[INFO] --- pitest:1.31.1:mutationCoverage (default-cli)\n"
            "ReportOptions[mode=NORMAL, historyInputLocation=null, reportCoverage=true]\n"
            "Gathering coverage for test Description [testClass=org.ExampleTest, name=one]\n"
            "All 1 tests were executed as part of discovery.\n"
            f"> KILLED {killed} SURVIVED {survived} TIMED_OUT {timeouts} NON_VIABLE 0 \n"
            f"> NO_COVERAGE {uncovered} EQUIVALENT 0 \n"
            f">> Generated {total} mutations Killed {killed + timeouts} (PIT)\n"
            "[INFO] BUILD SUCCESS\n")

    def write_xml(self, i, text):
        folder = self.folders[i]
        (folder / "pit-reports/mutations.xml").write_text(text)
        (folder / "run.json").write_text(json.dumps({
            "sha": self.run_id.sha, "run_id": "123", "attempt": "2", "module": MODULES[i],
            "seconds": 1, "digest": hashlib.sha256(text.encode()).hexdigest()}))

    def summary(self, minimum=80, matrix="success"):
        return summarize(self.run_id, self.results, "workflow_dispatch", "feature", minimum, matrix)

    def technical(self, matrix="success"):
        code, text = self.summary(0, matrix)
        self.assertEqual(code, 2, text)
        self.assertNotIn("Combined", text)
        self.assertNotIn("Candidates", text)
        self.assertFalse((self.results / "report.json").exists())

    def download(self, selected, available):
        output = Path("download-inputs")
        output.unlink(missing_ok=True)
        env = dict(os.environ, GITHUB_OUTPUT=str(output), MODULES=json.dumps(selected),
                   GITHUB_SHA=self.run_id.sha, GITHUB_RUN_ID=self.run_id.run_id,
                   GITHUB_RUN_ATTEMPT=self.run_id.attempt)
        subprocess.run([sys.executable, "-B", Path(__file__).with_name("pit.py"), "download-inputs"],
                       env=env, check=True)
        inputs = dict(line.split("=", 1) for line in output.read_text().splitlines())
        if len(selected) == 1:
            self.assertEqual(inputs["name"], self.run_id.artifact(selected[0]))
            self.assertEqual(inputs["pattern"], "")
        else:
            self.assertEqual(inputs["name"], "")
            self.assertEqual(inputs["pattern"], self.run_id.artifact("*"))
        # v8 unpacks one matching ZIP directly into path, even when using a pattern.
        matches = [folder for folder in available
                   if fnmatchcase(folder.name, inputs["name"] or inputs["pattern"])]
        for folder in matches:
            archive = shutil.make_archive(folder.name, "zip", root_dir=folder)
            dest = Path(inputs["path"])
            shutil.unpack_archive(archive, dest if len(matches) == 1 else dest / folder.name)

    def test_single_download_to_summary(self):
        workflow = (Path(__file__).parents[1] / "workflows/nightly-pit.yml").read_text()
        download_step = workflow.partition("uses: actions/download-artifact@")[2].partition("\n      - ")[0]
        for key in ("name", "pattern", "path"):
            self.assertIn(key + ": ${{ steps.download.outputs." + key + " }}", download_step)
        self.fixture(0, 95, 119)
        self.download(MODULES[:1], self.folders)
        for minimum, expected in ((80, 1), (0, 0)):
            code, text = summarize(self.run_id, RESULTS, "workflow_dispatch", "feature",
                                   minimum, "success", MODULES[:1])
            self.assertEqual(code, expected, text)
            self.assertIn("95/119", text)
            self.assertIn("PIT-01", text)
            self.assertTrue((RESULTS / "report.json").is_file())

    def test_actions_preview_and_archive_have_copyable_fields_for_each_candidate(self):
        self.fixture(0, 55, 72)
        self.download(MODULES[:3], self.folders[:3])
        preview = Path("step-summary")
        env = dict(os.environ, GITHUB_STEP_SUMMARY=str(preview), GITHUB_SHA=self.run_id.sha,
                   GITHUB_RUN_ID="123", GITHUB_RUN_ATTEMPT="2", GITHUB_REPOSITORY="owner/repo",
                   GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_REF_NAME="feature",
                   MODULES=json.dumps(MODULES[:3]), MATRIX_RESULT="success")
        result = subprocess.run([sys.executable, "-B", Path(__file__).with_name("pit.py"), "summary", "80"],
                                env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 1, result.stderr)
        archive = (RESULTS / "summary.md").read_text()
        self.assertEqual(preview.read_text(), archive)
        intro, *rest = archive.split("\n### ")
        self.assertIn('"findings=PIT-01, PIT-03"', intro)
        last_card, footer = rest[-1].split("\n## Create issues by module", 1)
        cards = rest[:-1] + [last_card]
        self.assertEqual(len(cards), 3)
        for i, card in enumerate(cards, 1):
            finding = f"PIT-{i:02d}"
            self.assertIn("[PIT - 2. Create issues](https://github.com/owner/repo/actions/workflows/create-pit-issues.yml)", card)
            combined = ("<details>\n<summary>Branch, run_id, findings</summary>\n\n"
                        "**Branch**\n\n```text\nmain\n```\n\n"
                        f"**run_id**\n\n```text\n123/2\n```\n\n"
                        f"**findings**\n\n```text\n{finding}\n```\n\n</details>")
            self.assertIn(combined, card)
            self.assertEqual(card.count("<details>"), 2)
            for field in ("Branch", "run_id", "findings"):
                self.assertNotIn(f"<summary>{field}</summary>", card)
            self.assertIn("starts issue creation immediately", card)
            self.assertIn('```cmd\ngh workflow run "create-pit-issues.yml" -R "owner/repo" --ref "main" '
                          f'-f "run_id=123/2" -f "findings={finding}"\n```', card)
        self.assertIn("starts issue creation immediately", footer)
        for module, finding in zip(MODULES[:3], ("PIT-01", "PIT-02", "PIT-03"), strict=True):
            command = (f'{module}\n\n```cmd\ngh workflow run "create-pit-issues.yml" -R "owner/repo" --ref "main" '
                       f'-f "run_id=123/2" -f "findings={finding}"\n```\n')
            self.assertIn(command, footer)

    def test_preview_size_counts_utf8_bytes_and_keeps_whole_cards(self):
        header = "# PIT mutation testing\n"
        first = "\n### PIT-01 · order-service\n" + "é" * (STEP_SUMMARY_LIMIT // 3)
        second = first.replace("PIT-01", "PIT-02")
        preview = step_summary(header + first + second)
        self.assertLessEqual(len(preview.encode()), STEP_SUMMARY_LIMIT)
        self.assertTrue(preview.startswith(header + first))
        self.assertNotIn("PIT-02", preview)
        self.assertIn("summary.md", preview)

    def test_no_commands_for_local_or_technical_results(self):
        _, local = summarize(self.run_id, self.results, "local", "main", 80, "success")
        _, failure = self.summary(matrix="failure")
        for text in (local, failure):
            self.assertNotIn("gh workflow run", text)
            self.assertNotIn("<summary>Branch, run_id, findings</summary>", text)
            self.assertNotIn("Create issues by module", text)

    def test_multiple_downloads_and_incomplete_matrix(self):
        for selected, available, expected in ((2, 1, 2), (2, 2, 0), (len(MODULES), len(MODULES), 0)):
            with self.subTest(selected=selected, available=available):
                modules = MODULES[:selected]
                self.download(modules, self.folders[:available])
                code, text = summarize(self.run_id, RESULTS, "workflow_dispatch", "feature",
                                       0, "success", modules)
                self.assertEqual(code, expected, text)
                if expected == 2:
                    self.assertIn("Technical failure", text)
                    self.assertFalse((RESULTS / "report.json").exists())
                shutil.rmtree(RESULTS)

    def test_selected_reports_only(self):
        def subset(modules):
            return summarize(self.run_id, self.results, "workflow_dispatch", "feature", 91,
                             "success", modules)

        for i in (0, 2, 3, 4, *range(6, len(MODULES))):
            shutil.rmtree(self.folders[i])
        self.assertEqual(subset(MODULES[1:2])[0], 2)  # unexpected extra report
        self.assertEqual(subset(MODULES)[0], 2)  # missing selected reports
        status, text = subset((MODULES[1], MODULES[5]))
        self.assertEqual(status, 1)
        for expected in ("2/8", "6/8", "PIT-01", "PIT-02", "123/2", "create-pit-issues.yml"):
            self.assertIn(expected, text)
        self.assertNotIn("PIT-03", text)
        self.assertNotIn(f"| {MODULES[0]} |", text)
        self.assertNotIn(f"/{MODULES[0]}/", text)
        report = json.loads((self.results / "report.json").read_text())
        self.assertEqual([f["module"] for f in report["findings"]], [MODULES[1], MODULES[5]])
        shutil.rmtree(self.folders[5])
        self.assertIn("1/8", subset(MODULES[1:2])[1])
        self.technical()

    def test_one_exact_weighted_gate_and_every_module(self):
        code, text = self.summary()
        self.assertEqual(code, 0)
        self.assertIn("80/100", text)
        for module in MODULES:
            self.assertIn(f"/blob/{self.run_id.sha}/{module}/src/main/java/org/Example.java#L1", text)
        self.fixture(0, 58, 72)
        code, text = self.summary()
        self.assertEqual(code, 1)
        self.assertIn("79/100", text)
        self.assertIn("tests reached the linked code in `Example.call()` but still passed", text)
        self.assertIn("`SURVIVED`", text)
        self.assertEqual(self.summary(0)[0], 0)
        self.fixture(0, 778, 972)
        code, text = self.summary()
        self.assertEqual(code, 1)
        self.assertIn("799/1000", text)

    def test_english_candidate_titles_in_report(self):
        self.fixture(0, 58, 72, uncovered=1)
        xml = (self.folders[0] / "pit-reports/mutations.xml").read_text()
        self.write_xml(0, xml.replace("removed call", "changed conditional boundary"))
        _, text = self.summary()
        prefix = "Transactional Outbox Pattern - [Test]: "
        titles = [line.strip("- `") for line in text.splitlines() if line.startswith("- `")]
        # One group per module for survivors, plus the uncovered mutation in the contract.
        self.assertEqual(len(titles), 9)
        self.assertEqual(titles.count(prefix + "Check the boundary in Example.call()"), 2)
        self.assertEqual(titles.count(prefix + "Cover Example.call()"), 7)
        footer = text.split("## Create issues by module", 1)[1]
        self.assertIn('outbox-events-contract\n\n```cmd\ngh workflow run "create-pit-issues.yml"', footer)
        self.assertIn('-f "findings=PIT-01, PIT-02"\n```\n', footer)
        self.assertNotIn('```\n\noutbox-events-contract\n', footer)

    def test_suggested_labels_follow_each_title(self):
        self.fixture(0, 58, 72, uncovered=1)
        self.fixture(5, 2, 4, uncovered=1)
        _, text = self.summary()
        lines = text.splitlines()
        labels = [lines[i + 1].strip() for i, line in enumerate(lines) if line.startswith("- `")]
        common = "Suggested labels: `testing`, `spring-boot`, `help wanted`, `up-for-grabs`"
        reactive = common + ", `spring-boot reactive`"
        # Two groups each in the first module and in notification-stub (index 5).
        self.assertEqual(labels, [common] * 3 + [reactive] + [common] * 4 + [reactive, common])
        self.assertEqual(text.count("Suggested labels:"), len(labels))

    def test_custom_thresholds(self):
        for killed in (54, 53):
            self.fixture(0, killed, 72)
            self.assertEqual(self.summary(75)[0], int(killed == 53))
        for i in range(len(MODULES)):
            self.fixture(i, 72 if not i else 4, 72 if not i else 4)
        self.assertEqual(self.summary(100)[0], 0)
        self.fixture(0, 71, 72)
        self.assertEqual(self.summary(100)[0], 1)
        self.fixture(0, 71, 72, timeouts=1)
        self.assertEqual(self.summary(100)[0], 0)

    def test_uncovered_in_denominator(self):
        self.fixture(0, 58, 72, uncovered=9)
        for i in range(1, len(MODULES)):
            self.fixture(i, 3, 4, uncovered=1)
        code, text = self.summary()
        self.assertEqual(code, 1)
        self.assertIn("79/100", text)
        self.assertIn("No test reached the linked code in `Example.call()`", text)
        self.assertIn("`NO_COVERAGE`", text)
        self.fixture(0, 0, 72, uncovered=72)
        self.technical()

    def test_missing_or_extra_report(self):
        extra = self.results / "load-tests"
        shutil.copytree(self.folders[1], extra)
        self.technical()
        shutil.rmtree(extra)
        xml = self.folders[-1] / "pit-reports/mutations.xml"
        xml.unlink()
        self.technical()

    def test_identical_reports_from_peer_modules(self):
        self.write_xml(3, (self.folders[1] / "pit-reports/mutations.xml").read_text())
        code, text = self.summary()
        self.assertEqual(code, 0, text)
        self.assertIn("80/100", text)

    def test_abstract_integration_base_is_not_expected(self):
        Path(MODULES[1], "src/test/java/org/AbstractIntegrationTest.java").write_text("abstract class A {}")
        code, text = self.summary()
        self.assertEqual(code, 0, text)
        Path(MODULES[1], "src/test/java/org/OtherIntegrationTest.java").write_text("class B {}")
        self.technical()

    def test_failed_job_or_wrong_provenance(self):
        for result in ("failure", "cancelled", "timed_out"):
            self.technical(result)
        path = self.folders[0] / "run.json"
        data = json.loads(path.read_text())
        for key in ("sha", "run_id", "attempt", "module", "digest"):
            with self.subTest(key=key):
                path.write_text(json.dumps({**data, key: "other"}))
                self.technical()

    def test_invalid_or_incomplete_xml(self):
        xml = (self.folders[0] / "pit-reports/mutations.xml").read_text()
        for invalid in ("", "<mutations>", "<mutations/>", '<mutations partial="true"/>',
                        xml.replace("true", "false", 2), xml.replace("org.Example", "org.Other"),
                        xml.replace('numberOfTestsRun="1"', 'numberOfTestsRun="0"'),
                        xml[:xml.rindex("<mutation ")] + "</mutations>"):
            self.write_xml(0, invalid)
            self.technical()
        for status in ("RUN_ERROR", "MEMORY_ERROR", "STARTED", "NOT_STARTED", "BAD"):
            self.write_xml(0, xml.replace("KILLED", status, 1))
            self.technical()

    def test_zero_test_kill_only_for_class_level_setup(self):
        xml = (self.folders[0] / "pit-reports/mutations.xml").read_text()
        setup = "org.ExampleTest.[engine:junit-jupiter]/[class:org.ExampleTest]"

        def zero_runs(status, killer):
            entry = f'status="{status}" detected="{str(status == "KILLED").lower()}" numberOfTestsRun='
            return xml.replace(entry + '"1">', f'{entry}"0"><killingTest>{killer}</killingTest>', 1)

        self.write_xml(0, zero_runs("KILLED", setup))
        code, text = self.summary()
        self.assertEqual(code, 0, text)
        self.assertIn("80/100", text)
        for status, killer in (("KILLED", ""), ("KILLED", setup + "/[method:one()]"),
                               ("KILLED", setup.replace("class:org.ExampleTest", "class:org.OtherTest")),
                               ("SURVIVED", setup)):
            with self.subTest(status=status, killer=killer):
                self.write_xml(0, zero_runs(status, killer))
                self.technical()

    def test_no_discovery_or_unsubstantiated_partial_flag(self):
        path = self.folders[0] / "pit.log"
        log = path.read_text()
        for before, after in (("NORMAL", "DRY_RUN"), ("All 1 tests", "All 0 tests"),
                              ("historyInputLocation=null", "historyInputLocation=cached"),
                              ("testClass=org.ExampleTest", "testClass=org.OtherIT"),
                              ("Tests run: 1", "Tests run: 2"), ("1.31.1", "unknown"),
                              ("reportCoverage=true", "reportCoverage=false"),
                              ("Generated 72", "Generated 73"), ("KILLED 59", "KILLED 58"),
                              ("BUILD SUCCESS", "BUILD FAILURE")):
            with self.subTest(before=before):
                path.write_text(log.replace(before, after))
                self.technical()
