"""Run one PIT job or check the selected modules (Python 3.10+)."""

import argparse
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ET


MODULES = (
    "outbox-events-contract",
    "order-service",
    "order-service-reactive",
    "order-service-vt",
    "order-service-debezium",
    "notification-stub",
    "notification-stub-reactive",
    "notification-stub-vt",
)
DETECTED = {"KILLED": True, "SURVIVED": False, "NO_COVERAGE": False,
            "TIMED_OUT": True, "NON_VIABLE": True, "EQUIVALENT": True}
RESULTS = Path("pit-results")
REPOSITORY = "KHolodilin/spring-transactional-outbox-kafka"
ISSUE_LABELS = ("testing", "spring-boot", "help wanted", "up-for-grabs")
MODULE_LABELS = {"order-service-reactive": ("spring-boot reactive",),
                 "notification-stub-reactive": ("spring-boot reactive",)}
# Abstract base of the *IT tests. Keep in sync with excludedTestClasses in pom.xml.
ABSTRACT_TEST_BASE = "AbstractIntegrationTest"
STEP_SUMMARY_LIMIT = 1024 * 1024
TEST_ISSUE = Path(__file__).with_name("pit-test-issue.md").read_text(encoding="utf-8").rstrip()


def selected_modules(event, inputs):
    if event == "schedule":
        return MODULES
    selected = []
    for module in MODULES:
        value = inputs.get(module, True)
        if value is True or value == "true":
            selected.append(module)
        elif value is not False and value != "false":
            raise ValueError(f"Expected a checkbox value for {module}")
    if not selected:
        raise ValueError("Select at least one PIT module")
    return tuple(selected)


def threshold(event, ref, inputs):
    if event == "schedule" and ref == "refs/heads/main":
        return 80
    if event != "workflow_dispatch" or not ref.startswith("refs/heads/"):
        raise ValueError("Expected a manual branch run or a scheduled run on main")
    value = str(inputs.get("threshold", 80))
    if not re.fullmatch(r"[0-9]+", value) or int(value) > 100:
        raise ValueError("threshold must be an integer from 0 through 100")
    return int(value)


@dataclass(frozen=True)
class Run:
    sha: str
    run_id: str
    attempt: str

    def artifact(self, module):
        return f"pit-{self.run_id}-{self.attempt}-{module}"


def download_inputs(run, modules):
    # download-artifact@v8 adds artifact directories only for multiple matches.
    # Select by the requested matrix, never by how many jobs happened to succeed.
    if not modules or any(module not in MODULES for module in modules):
        raise ValueError("Invalid PIT download selection")
    if len(modules) == 1:
        name = run.artifact(modules[0])
        return {"name": name, "pattern": "", "path": str(RESULTS / name)}
    return {"name": "", "pattern": run.artifact("*"), "path": str(RESULTS)}


def run_module(run, module, results):
    """Keep logs and any PIT output even when Maven fails. Only stamp successful runs."""
    dest = results / run.artifact(module)
    dest.mkdir(parents=True)
    reports = Path(module, "target/pit-reports")
    started = time.monotonic()
    mvn = ["mvn", "-B", "-ntp", "-pl", module, "-Djacoco.skip=true"]
    with (dest / "build.log").open("w") as log:
        # Every service needs the installed outbox-events-contract JAR.
        subprocess.run(mvn + ["-am", "clean", "install", "-DskipTests", "-DskipITs"],
                       stdout=log, stderr=subprocess.STDOUT, check=True)
    try:
        with (dest / "pit.log").open("w") as log:
            subprocess.run(mvn + ["-Ppitest", "-DfailIfNoTests=true", "test",
                                  "org.pitest:pitest-maven:mutationCoverage"],
                           stdout=log, stderr=subprocess.STDOUT, check=True)
    finally:
        if reports.is_dir():
            shutil.copytree(reports, dest / "pit-reports")
    xml = dest / "pit-reports/mutations.xml"
    metadata = dict(asdict(run), module=module, seconds=round(time.monotonic() - started),
                    digest=hashlib.sha256(xml.read_bytes()).hexdigest())
    (dest / "run.json").write_text(json.dumps(metadata))


def check_discovery(module, log):
    """Compare local test classes and per-class Surefire counts to PIT's coverage pass."""
    test_root = Path(module, "src/test/java")
    expected = {p.relative_to(test_root).with_suffix("").as_posix().replace("/", ".")
                for p in test_root.rglob("*Test.java") if p.stem != ABSTRACT_TEST_BASE}
    surefire = {name: int(n) for n, name in re.findall(
        r"Tests run: (\d+), Failures: 0, Errors: 0, Skipped: 0, .*? -- in (\S+)", log)}
    pit = Counter(re.findall(r"Gathering coverage for test Description \[testClass=([^,]+),", log))
    tests = sum(pit.values())
    if (not tests or set(pit) != expected or dict(pit) != surefire
            or f"All {tests} tests were executed as part of discovery." not in log
            or "ReportOptions[mode=NORMAL," not in log or "historyInputLocation=null," not in log):
        raise ValueError(f"unexpected mode, history or test discovery: Surefire={surefire}, PIT={dict(pit)}")
    return tests


def detected_count(counts):
    return sum(counts[s] for s in counts if DETECTED[s])


def check_statistics(log, counts):
    # Match the final statistics and independent per-mutator status breakdown.
    totals = re.findall(r"^>> Generated (\d+) mutations Killed (\d+) ", log, re.M)
    statuses = Counter()
    for line in re.findall(r"^> (?:[A-Z_]+ \d+ *)+$", log, re.M):
        for status, n in re.findall(r"([A-Z_]+) (\d+)", line):
            statuses[status] += int(n)
    if (totals != [(str(counts.total()), str(detected_count(counts)))]
            or counts != statuses or "[INFO] BUILD SUCCESS" not in log):
        raise ValueError("XML does not match the completed PIT run and status totals")


def killed_in_setup(status, killing_test):
    """PIT counts no tests when a mutant fails in class-level setup such as @BeforeAll."""
    return status == "KILLED" and bool(re.fullmatch(
        r"([\w.$]+)\.\[engine:junit-jupiter\]/\[class:\1\]", killing_test or ""))


def parse_mutations(module, xml, log):
    root = ET.fromstring(xml)
    # PIT 1.31.1 XMLReportFactory passes shouldReportCoverage() to the XML
    # listener's 'partial' parameter, even for a full run. Never edit the XML.
    # Only allow that marker for the pinned producer with independent evidence.
    partial = root.get("partial", "false")
    if (root.tag != "mutations" or not len(root)
            or partial not in ("true", "false")
            or (partial == "true" and ("pitest:1.31.1:mutationCoverage" not in log
                                       or "reportCoverage=true" not in log))):
        raise ValueError("empty, partial or invalid mutations XML")
    counts = Counter()
    candidates = defaultdict(list)
    seen = set()
    for mutation in root:
        status = mutation.get("status")
        runs = int(mutation.get("numberOfTestsRun", "-1"))
        if (mutation.tag != "mutation" or status not in DETECTED
                or mutation.get("detected") != str(DETECTED[status]).lower()
                or runs < 0
                or (status in ("KILLED", "SURVIVED") and not runs
                    and not killed_in_setup(status, mutation.findtext("killingTest")))
                or (status == "NO_COVERAGE" and runs)):
            raise ValueError(f"invalid or unfinished status/detected: {mutation.attrib}")
        fields = [mutation.findtext(key) for key in (
            "mutatedClass", "mutatedMethod", "methodDescription", "mutator",
            "description", "sourceFile", "lineNumber", "indexes/index")]
        if not all(fields):
            raise ValueError("incomplete mutation")
        cls, method, signature, mutator, description, filename, line, index = fields
        source = Path(module, "src/main/java", cls.split("$")[0].replace(".", "/") + ".java")
        if (not re.fullmatch(r"[\w.$]+", cls) or source.name != filename
                or not source.is_file() or not 1 <= int(line) <= len(source.read_text().splitlines())):
            raise ValueError(f"invalid source for {module}: {cls}:{line}")
        identity = (cls, method, signature, mutator, int(index))
        if identity in seen:
            raise ValueError(f"duplicate mutation: {identity}")
        seen.add(identity)
        counts[status] += 1
        if not DETECTED[status]:
            candidates[cls, method + signature, mutator, description, status].append(int(line))
    if counts["NO_COVERAGE"] == len(root):
        raise ValueError("all mutations uncovered; check JUnit discovery and class selection")
    check_statistics(log, counts)
    return counts, candidates


def read_module(run, module, folder):
    metadata = json.loads((folder / "run.json").read_text())
    xml = (folder / "pit-reports/mutations.xml").read_bytes()
    digest = hashlib.sha256(xml).hexdigest()
    if (not isinstance(metadata, dict) or metadata.get("module") != module
            or any(metadata.get(k) != v for k, v in asdict(run).items())
            or metadata.get("digest") != digest or type(metadata.get("seconds")) is not int
            or metadata["seconds"] < 0):
        raise ValueError("wrong module, SHA, run, attempt, duration or XML digest")
    if not (folder / "pit-reports/index.html").stat().st_size:
        raise ValueError("empty HTML report")
    log = (folder / "pit.log").read_text()
    tests = check_discovery(module, log)
    counts, candidates = parse_mutations(module, xml, log)
    return digest, tests, counts, candidates, metadata["seconds"]


def row(name, tests, counts, seconds):
    detected = detected_count(counts)
    total = counts.total()
    values = " | ".join(str(counts[s]) for s in DETECTED)
    return (f"| {name} | {tests} | {detected}/{total} | {100 * detected / total:.2f}% "
            f"| {values} | {seconds}s |")


def method_target(cls, method):
    owner = re.sub(r"\$\d+$", "", cls.split(".")[-1]).replace("$", ".")
    name = re.sub(r"^lambda\$(.+)\$\d+$", r"\1", method.split("(")[0])
    # javac names lambdas in constructors lambda$new$N.
    in_constructor = name == "<init>" or method.startswith("lambda$new$")
    return f"{owner} constructor" if in_constructor else f"{owner}.{name}()"


def test_guidance(target, description):
    """Keep the title and suggested assertion grounded in the mutation, not assumed business rules."""
    if description.startswith("removed call to "):
        call = description.rsplit("/", 1)[-1].replace("::", ".").replace("$", ".")
        return (f"Verify the call to {call}() in {target}",
                f"Check the observable effect of `{call}()` so the test catches a missing call.")
    if description == "changed conditional boundary":
        return (f"Check the boundary in {target}",
                "Test the exact boundary and values on either side. Assert the outcome for each case.")
    if description == "negated conditional":
        return (f"Cover both branches in {target}",
                "Choose inputs that make the condition true and false. Assert the outcome of each branch.")
    if "return" in description:
        check = "Assert the exact value the method should return."
        if " with " in description:
            replacement = description.split(" with ", 1)[1].split(" for ", 1)[0]
            check = f"Choose a case where the expected return value differs from `{replacement}`. {check}"
        return f"Verify the return value of {target}", check
    if description.startswith("Replaced ") and " with " in description:
        operation = description.removeprefix("Replaced ").split(" with ")[0]
        return (f"Check {operation} in {target}",
                "Pick inputs for which the two operations give different results. Assert the expected result.")
    return f"Cover {target}", "Choose an input that distinguishes the original code from the PIT change and assert the result."


def finding_key(finding):
    # A source line can move, and the same group can have a different ordinal next run.
    identity = [finding[k] for k in ("module", "class", "method", "mutator", "description", "status")]
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


def issue_body(finding, target, links, check):
    if finding["status"] == "NO_COVERAGE":
        problem = f"No test reached the linked code in `{target}` during this PIT run (`NO_COVERAGE`)."
        action = "Add a test that exercises this path."
    else:
        problem = (f"The tests reached the linked code in `{target}` but still passed "
                   "when PIT changed it (`SURVIVED`).")
        action = "Add or strengthen a test for this behavior."
    return TEST_ISSUE.format(problem=problem, action=action, check=check,
                             description=finding["description"], module=finding["module"],
                             links=links, mutator=finding["mutator"].split(".")[-1])


def draft(report, finding):
    module, cls, method = finding["module"], finding["class"], finding["method"]
    source = cls.split("$")[0].replace(".", "/") + ".java"
    base = f"https://github.com/{report['repository']}"
    url = f"{base}/blob/{report['sha']}/{module}/src/main/java/{source}"
    links = ", ".join(f"[L{i}]({url}#L{i})" for i in finding["lines"])
    target = method_target(cls, method)
    subject, check = test_guidance(target, finding["description"])
    title = f"Transactional Outbox Pattern - [Test]: {subject}"
    body = issue_body(finding, target, links, check)
    if report["event"] != "local":
        body += (f"\n\n[{finding['id']} · run {report['run_id']} · attempt {report['attempt']}]"
                 f"({base}/actions/runs/{report['run_id']}/attempts/{report['attempt']})")
    return title, [*ISSUE_LABELS, *MODULE_LABELS.get(module, ())], body


def heading(report):
    return ["# PIT mutation testing", "",
            f"{report['event']} · branch `{report['branch']}` · SHA `{report['sha']}` · "
            f"threshold **{report['threshold']}%** · modules **{len(report['modules'])}/{len(MODULES)}**",
            f"Run ID `{report['run_id']}` · attempt `{report['attempt']}`", ""]


def gh_command(repo, reference, findings):
    return (f'gh workflow run "create-pit-issues.yml" -R "{repo}" --ref "main" '
            f'-f "run_id={reference}" -f "findings={findings}"')


def publication_fields(repo, reference, finding_id, workflow_link):
    lines = [f"{workflow_link} → **Run workflow**", "",
             "<details>", "<summary>Branch, run_id, findings</summary>", ""]
    for field, value in (("Branch", "main"), ("run_id", reference), ("findings", finding_id)):
        lines += [f"**{field}**", "", "```text", value, "```", ""]
    lines += ["</details>", ""]
    lines += ["<details>", "<summary>Windows cmd.exe — running this command starts issue creation immediately</summary>",
              "", "```cmd", gh_command(repo, reference, finding_id),
              "```", "", "</details>", ""]
    return lines


def module_commands(report, repo, reference):
    """One visible Windows command per module, with every finding ID from that module."""
    grouped = []
    for finding in report["findings"]:
        if not grouped or grouped[-1][0] != finding["module"]:
            grouped.append((finding["module"], [finding["id"]]))
        else:
            grouped[-1][1].append(finding["id"])
    if not grouped:
        return []
    lines = ["## Create issues by module", "",
             "Running a Windows cmd.exe command starts issue creation immediately.", ""]
    for module, ids in grouped:
        lines += [module, "", "```cmd", gh_command(repo, reference, ", ".join(ids)), "```", ""]
    return lines


def render(report):
    total = Counter()
    seconds = tests = 0
    rows = []
    for item in report["modules"]:
        counts = Counter(item["counts"])
        rows.append(row(item["module"], item["tests"], counts, item["seconds"]))
        total.update(counts)
        seconds += item["seconds"]
        tests += item["tests"]
    passed = 100 * detected_count(total) >= report["threshold"] * total.total()
    lines = heading(report) + [
        "**Passed**" if passed else "**Below threshold**", "",
        "| Module | Tests | D/N | Score | " + " | ".join(DETECTED) + " | Duration |",
        "|---|" + "---:|" * (len(DETECTED) + 4),
        *rows, row("**Combined**", tests, total, seconds), "",
        "Duration sums module build and test times, not parallel wall time. "
        "TIMED_OUT counts detected mutants, not job timeouts.", "",
        "## Candidates for manual review", ""]
    repo = report["repository"]
    reference = f"{report['run_id']}/{report['attempt']}"
    workflow_link = f"[PIT - 2. Create issues](https://github.com/{repo}/actions/workflows/create-pit-issues.yml)"
    show_fields = report["event"] != "local"
    if report["event"] != "local":
        lines += [f"{workflow_link} on `main` with `{reference}` and the reviewed IDs only.", ""]
    if show_fields and len(report["findings"]) > 1:
        example = "PIT-01, PIT-03" if len(report["findings"]) >= 3 else "PIT-01, PIT-02"
        lines += [f"For multiple findings from this attempt, use comma-separated IDs, e.g. `{example}` in **findings** "
                  f"or replace the command's last argument with `\"findings={example}\"`.", ""]
    for finding in report["findings"]:
        title, labels, body = draft(report, finding)
        lines += [f"### {finding['id']} · {finding['module']}", "",
                  f"- `{title}`  ", "  Suggested labels: " + ", ".join(f"`{v}`" for v in labels),
                  "", body, ""]
        if show_fields:
            lines += publication_fields(repo, reference, finding["id"], workflow_link)
    if show_fields:
        lines += module_commands(report, repo, reference)
    return int(not passed), "\n".join(lines)


def step_summary(markdown):
    """Keep complete candidates in the 1 MiB Actions preview; never trim the archive."""
    data = markdown.encode()
    if len(data) <= STEP_SUMMARY_LIMIT:
        return markdown
    notice = "\n\n**Preview shortened.** Download the `pit-summary` artifact for the full `summary.md`.\n"
    end = data.rfind(b"\n### PIT-", 0, STEP_SUMMARY_LIMIT - len(notice.encode()))
    return (data[:end].decode() if end >= 0 else "# PIT mutation testing") + notice


def summarize(run, results, event, branch, minimum, matrix, modules=MODULES):
    output = results / "report.json"
    output.unlink(missing_ok=True)
    report = dict(asdict(run), version=1, repository=os.environ.get("GITHUB_REPOSITORY", REPOSITORY),
                  event=event, branch=branch, threshold=minimum, modules=[], findings=[])
    errors = []
    if matrix != "success":
        errors.append(f"Matrix result: {matrix}")
    folders = {m: results / run.artifact(m) for m in modules}
    expected = {p / "pit-reports/mutations.xml" for p in folders.values()}
    if not modules or set(results.rglob("mutations.xml")) != expected:
        errors.append("Expected exactly one report per selected module from this attempt.")
    for module, folder in folders.items():
        item = {"module": module}
        report["modules"].append(item)
        try:
            # Peer modules such as order-service and order-service-vt share most of their
            # code, so identical XML is legitimate. run.json binds each report to its module.
            _, n, counts, candidates, duration = read_module(run, module, folder)
        except (OSError, ValueError, ET.ParseError) as exc:
            errors.append(f"{module}: {exc}")
            continue
        item.update(tests=n, seconds=duration, counts=counts)
        for (cls, method, mutator, description, status), numbers in sorted(candidates.items()):
            report["findings"].append({
                "id": f"PIT-{len(report['findings']) + 1:02d}", "module": module,
                "class": cls, "method": method, "mutator": mutator, "description": description,
                "status": status, "lines": sorted(set(numbers)), "count": len(numbers)})
    if errors:
        lines = heading(report) + ["## Technical failure", "", *[f"- {e}" for e in errors], "",
                                   "Check the module artifacts and re-run **all jobs** together."]
        return 2, "\n".join(lines)
    result = render(report)
    output.write_text(json.dumps(report))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("validate")
    commands.add_parser("download-inputs")
    commands.add_parser("run").add_argument("module", choices=MODULES)
    commands.add_parser("summary").add_argument("minimum", type=int, choices=range(101))
    commands.add_parser("local").add_argument("minimum", nargs="?", default="80")
    args = parser.parse_args()
    env = os.environ
    if args.command == "validate":
        event = json.loads(Path(env["GITHUB_EVENT_PATH"]).read_text())
        inputs = event.get("inputs") or {}
        minimum = threshold(env["GITHUB_EVENT_NAME"], env["GITHUB_REF"], inputs)
        modules = selected_modules(env["GITHUB_EVENT_NAME"], inputs)
        with Path(env["GITHUB_OUTPUT"]).open("a") as out:
            print(f"threshold={minimum}", f"modules={json.dumps(modules)}", sep="\n", file=out)
        return 0
    if args.command == "local":
        minimum = threshold("workflow_dispatch", "refs/heads/local", {"threshold": args.minimum})
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        branch = subprocess.check_output(["git", "branch", "--show-current"], text=True).strip()
        run = Run(sha, "local", "1")
        results = Path(tempfile.mkdtemp(prefix="pit-"))
        print(f"Reports: {results}", flush=True)
        matrix = "success"
        for module in MODULES:
            print(f"Running {module}", flush=True)
            try:
                run_module(run, module, results)
            except (subprocess.CalledProcessError, OSError) as exc:
                print(exc, file=sys.stderr)
                matrix = "failure"
        status, text = summarize(run, results, "local", branch, minimum, matrix)
    else:
        run = Run(env["GITHUB_SHA"], env["GITHUB_RUN_ID"], env["GITHUB_RUN_ATTEMPT"])
        if args.command == "run":
            run_module(run, args.module, RESULTS)
            return 0
        modules = json.loads(env["MODULES"])
        if args.command == "download-inputs":
            with Path(env["GITHUB_OUTPUT"]).open("a") as out:
                for key, value in download_inputs(run, modules).items():
                    print(f"{key}={value}", file=out)
            return 0
        results = RESULTS
        status, text = summarize(run, results, env["GITHUB_EVENT_NAME"], env["GITHUB_REF_NAME"],
                                 args.minimum, env["MATRIX_RESULT"], modules)
    results.mkdir(exist_ok=True)
    markdown = text + "\n"
    (results / "summary.md").write_text(markdown)
    if args.command == "summary" and env.get("GITHUB_STEP_SUMMARY"):
        Path(env["GITHUB_STEP_SUMMARY"]).write_text(step_summary(markdown))
    print(text)
    return status


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        print(f"PIT: {error}", file=sys.stderr)
        sys.exit(2)
