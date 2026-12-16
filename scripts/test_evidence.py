"""Regression checks for the evidence gate. All reports here are temporary fixtures."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import evidence


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.target = Path(tmp.name)
        for folder in ("surefire-reports", "pacts", "allure-results"):
            (self.target / folder).mkdir()
        self.xml = self.target / "surefire-reports/TEST-Example.xml"
        self.xml.write_text(
            '<testsuite name="lab.Example" tests="2" skipped="0" failures="0" errors="0">'
            '<testcase classname="lab.Example" name="read(String)[1]"/>'
            '<testcase classname="lab.Example" name="read(String)[2]"/></testsuite>')
        self.pact = self.target / evidence.PACT
        self.pact.write_text('{"messages":[{"description":"an event"}]}')
        self.result(1)
        self.result(2)
        minimum = patch.object(evidence, "MINIMUM", {"Example": 2})
        minimum.start()
        self.addCleanup(minimum.stop)

    def result(self, index, name="lab.Example.read", status="passed", uid=None):
        path = self.target / f"allure-results/{index}-result.json"
        path.write_text(json.dumps({"uuid": uid or str(index), "fullName": name, "status": status}))

    def assert_fails(self, issue):
        report = evidence.collect(self.target)
        self.assertEqual("FAIL", report["verdict"])
        self.assertIn(issue, evidence.markdown(report))

    def test_parameterized_cases_share_a_method(self):
        self.assertEqual("PASS", evidence.collect(self.target)["verdict"])

    def test_wrong_method_with_same_result_count(self):
        self.result(2, name="lab.Example.another")
        self.assert_fails("invocation counts")

    def test_duplicate_allure_uuid(self):
        self.result(2, uid="1")
        self.assert_fails("duplicate Allure")

    def test_broken_allure_result_despite_passing_junit(self):
        self.result(2, status="broken")
        self.assert_fails("did not pass")

    def test_inconsistent_junit_totals(self):
        self.xml.write_text(self.xml.read_text().replace("/>", "><skipped/></testcase>", 1))
        self.assert_fails("inconsistent JUnit")

    def test_missing_report(self):
        self.xml.unlink()
        self.assert_fails("Expected at least 2 cases")

    def test_malformed_inputs_still_produce_summary(self):
        self.xml.write_text("<bad")
        self.pact.write_text("{")
        self.assert_fails("Invalid JUnit")
        self.assert_fails("invalid JSON")

    def test_unsuccessful_build_with_green_reports(self):
        (self.target / "verification.json").write_text('{"exitCode": 1}')
        self.assert_fails("exited with code 1")

    @patch("scripts.evidence.subprocess.run")
    def test_bootstrap_failure_discards_previous_results(self, command):
        command.return_value.returncode = 2
        evidence.verify(self.target, "testcontainers")
        self.assert_fails("exited with code 2")
        self.assertEqual(0, evidence.collect(self.target)["tests"])
