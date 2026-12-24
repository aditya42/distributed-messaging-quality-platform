"""Check JUnit, Allure and Pact together, including when verification fails."""
import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET

MINIMUM = {"OrderContractTest": 1, "ConsumerTest": 12, "QualityReportTest": 3,
           "OrderProviderIT": 1, "MessagingIT": 12}
COUNTERS = {"failure": "failures", "error": "errors", "skipped": "skipped"}
COMMANDS = {
    "testcontainers": ["mvn", "-B", "-ntp", "-Pintegration", "clean", "verify"],
    "compose": ["bash", "scripts/verify-compose.sh"],
}
PACT = "pacts/OrderProjections-OrderService.json"


def read_object(path, problems):
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return data
    except (OSError, ValueError):
        pass
    problems.append(f"Missing or invalid JSON in {path.name}")
    return {}


def collect(target):
    suites, problems, cases = {}, [], []
    junit_methods, allure_methods = Counter(), Counter()
    execution = target / "verification.json"
    run = read_object(execution, problems) if execution.exists() else {}
    if execution.exists() and run.get("exitCode") != 0:
        problems.append(f"Verification command exited with code {run.get('exitCode')}")
    for folder in ("surefire-reports", "failsafe-reports"):
        for path in sorted((target / folder).glob("TEST-*.xml")):
            try:
                root = ET.parse(path).getroot()
                name = root.attrib["name"].split(".")[-1]
                values = {k: int(root.attrib[k]) for k in ("tests", *COUNTERS.values())}
                records = [(c.attrib["classname"], c.attrib["name"],
                            next((tag for tag in COUNTERS if c.find(tag) is not None), "pass"))
                           for c in root.findall("testcase")]
            except (ET.ParseError, OSError, KeyError, ValueError):
                problems.append(f"Invalid JUnit report {path.name}")
                continue
            counts = Counter(status for _, _, status in records)
            if (name in suites or len(records) != values["tests"]
                    or any(counts[tag] != values[field] for tag, field in COUNTERS.items())):
                problems.append(f"Duplicate or inconsistent JUnit report for {name}")
            suites[name] = values
            if any(counts[tag] for tag in COUNTERS):
                problems.append(f"Review {name}")
            for owner, case, status in records:
                # JUnit and Allure format parameterized tests and Pact examples differently.
                method = case.split("(", 1)[0].split("[", 1)[0]
                junit_methods[f"{owner}.{method}"] += 1
                cases.append({"suite": name, "case": case, "status": status})
    for name, count in MINIMUM.items():
        if suites.get(name, {}).get("tests", 0) < count:
            problems.append(f"Expected at least {count} cases in {name}")
    messages = read_object(target / PACT, problems).get("messages")
    if not isinstance(messages, list) or not messages:
        problems.append("Missing message contract")
    results = sorted((target / "allure-results").glob("*-result.json"))
    statuses, seen = Counter(), set()
    for path in results:
        item = read_object(path, problems)
        uid, name = item.get("uuid"), item.get("fullName")
        if not isinstance(uid, str) or not uid or uid in seen or not isinstance(name, str) or not name:
            problems.append(f"Invalid or duplicate Allure result {path.name}")
            continue
        seen.add(uid)
        allure_methods[name] += 1
        statuses[str(item.get("status", "unknown"))] += 1
    if len(results) != len(cases) or junit_methods != allure_methods:
        problems.append("Allure methods or invocation counts differ from JUnit")
    if statuses["passed"] != len(results):
        problems.append("Some Allure results did not pass")
    return {"verdict": "FAIL" if problems else "PASS", "tests": len(cases),
            "allureResults": len(results), "allureStatuses": dict(sorted(statuses.items())),
            "execution": run, "suites": suites, "problems": problems, "cases": cases}


def markdown(report):
    lines = ["# Messaging quality verification", "",
             f"**{report['verdict']}** · {report['tests']} tests · {report['allureResults']} Allure results",
             "", "| Suite | Tests | Failures | Errors | Skipped |", "|---|---:|---:|---:|---:|"]
    for name, counts in report["suites"].items():
        lines.append("| " + name + " | " + " | ".join(str(c) for c in counts.values()) + " |")
    if report["problems"]:
        lines += ["", "## Issues", ""] + ["- " + issue for issue in report["problems"]]
    lines += ["", "## Broker scenarios", ""]
    for case in report["cases"]:
        if case["suite"] == "MessagingIT":
            lines.append(f"- {case['status'].upper()} · {case['case']}")
    return "\n".join(lines) + "\n"


def verify(target, mode):
    # A bootstrap error can happen before Maven reaches 'clean'. Ignore previous results.
    for pattern in ("*-reports/TEST-*.xml", "allure-results/*-result.json", PACT,
                    "verification.json", "evidence.json", "evidence.md"):
        for path in target.glob(pattern):
            path.unlink()
    try:
        code = subprocess.run(COMMANDS[mode], check=False).returncode
    except OSError as exc:
        print(exc, file=sys.stderr)
        code = 127
    target.mkdir(exist_ok=True)
    (target / "verification.json").write_text(json.dumps({"mode": mode, "exitCode": code}) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", choices=COMMANDS, help="Run a clean verification before reading reports")
    mode = parser.parse_args().run
    target = Path("target")
    if mode:
        verify(target, mode)
    target.mkdir(exist_ok=True)
    report = collect(target)
    (target / "evidence.json").write_text(json.dumps(report, indent=2) + "\n")
    output = markdown(report)
    (target / "evidence.md").write_text(output, encoding="utf-8")
    print(output)
    return 0 if report["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
