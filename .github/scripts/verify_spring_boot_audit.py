#!/usr/bin/env python3
"""Verify the published Spring Boot, JPA, and Testcontainers sample.

The sample runs against PostgreSQL in a Testcontainers container and consumes the published
QueryAudit 0.7.2 artifacts. This script runs the passing suite and four intentional regressions,
checks Gradle exit codes, JUnit XML, the JSON report, and the HTML report, and keeps every
artifact under examples/spring-boot-audit/build/reports/spring-boot-audit-verification/.

Exit codes:
  0  every scenario produced the documented result
  1  a scenario did not match its expected test result, report, or artifact
  2  usage or configuration error (unknown option, sample project missing)

The JSON verdict written to --verdict (status, exitCode, cases) is intended for tools such as
coding agents. Run this same script in CI before accepting a change; do not trust a verdict
produced elsewhere.
"""

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET


PUBLISHED_VERSION = "0.7.2"
CASE_TIMEOUT_SECONDS = 600

FINDINGS_CLASS = "example.orders.OrderFindingsTest"
BUDGET_CLASS = "example.orders.OrderBudgetTest"
CONTRACT_CLASS = "example.orders.OrderContractTest"

N_PLUS_ONE = "example.orders.OrderFindingsTest.nPlusOneIsCaught"
MISSING_INDEX = "example.orders.OrderFindingsTest.missingIndexIsCaught"
QUERY_BUDGET = "example.orders.OrderBudgetTest.queryBudgetIsEnforced"
UNEXPECTED_WRITE = "example.orders.OrderBudgetTest.readPathDoesNotWrite"
CONTRACT = "example.orders.OrderContractTest.orderDashboardQueryCountsStayWithinContract"


class VerificationError(Exception):
    pass


class ConfigurationError(Exception):
    pass


def require(condition, message):
    if not condition:
        raise VerificationError(message)


def test_id(test_class, method):
    return f"[engine:junit-jupiter]/[class:{test_class}]/[method:{method}]"


def gradle_wrapper(repository):
    return repository / ("gradlew.bat" if os.name == "nt" else "gradlew")


def read_json(path):
    require(path.is_file(), f"Missing JSON report: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def load_suite(junit_dir, test_class):
    path = junit_dir / f"TEST-{test_class}.xml"
    require(path.is_file(), f"Missing JUnit XML for {test_class}; the test may not have run")
    suite = ET.parse(path).getroot()
    require(suite.tag == "testsuite" and suite.get("name") == test_class, "Unexpected JUnit XML document")
    require(
        suite.get("errors") == "0" and suite.get("skipped") == "0",
        f"{test_class} reported errors or skipped tests",
    )
    return suite


def outcomes(suite):
    """Map test method name to (outcome, failure text) for one testsuite."""
    result = {}
    for case in suite.findall("testcase"):
        name = case.get("name")
        failures = case.findall("failure")
        errors = case.findall("error")
        skipped = case.findall("skipped")
        if failures:
            text = "\n".join((failure.get("message", "") + "\n" + (failure.text or "")) for failure in failures)
            result[name] = ("failed", text)
        elif errors:
            result[name] = ("error", "\n".join(error.get("message", "") for error in errors))
        elif skipped:
            result[name] = ("skipped", "")
        else:
            result[name] = ("passed", "")
    return result


def expect_tests(junit_dir, test_class, expected):
    """Require one entry per expected method with its outcome: 'passed' or 'failed'."""
    suite = load_suite(junit_dir, test_class)
    require(suite.get("tests") == str(len(expected)), f"{test_class}: expected {len(expected)} tests")
    actual = outcomes(suite)
    require(set(actual) == set(expected), f"{test_class}: unexpected test methods {sorted(actual)}")
    for method, (wanted, needles) in expected.items():
        outcome, text = actual[method]
        require(outcome == wanted, f"{test_class}.{method}: expected {wanted}, got {outcome}: {text[:400]}")
        for needle in needles:
            require(needle in text, f"{test_class}.{method}: missing {needle!r} in failure output")
    return actual


def query_counts(report):
    return Counter(query.get("sql", "").split(" ", 1)[0].upper() for query in report.get("queries", []))


def query_audit_run(repository, artifact_root, name, flags=(), tests=()):
    sample = repository / "examples" / "spring-boot-audit"
    reports = sample / "build" / "reports" / "query-audit"
    junit_dir = sample / "build" / "test-results" / "test"
    archive = artifact_root / name
    for stale in (reports, junit_dir, archive):
        shutil.rmtree(stale, ignore_errors=True)
    archive.mkdir(parents=True, exist_ok=True)

    command = [
        str(gradle_wrapper(repository)),
        "-p",
        str(sample),
        "test",
        "--rerun-tasks",
        "--no-build-cache",
        "--console=plain",
        *flags,
    ]
    for test in tests:
        command += ["--tests", test]
    print(f"Verifying {name}", flush=True)
    log_path = archive / "gradle.log"
    with log_path.open("w", encoding="utf-8", errors="replace") as log:
        result = subprocess.run(
            command, cwd=repository, stdout=log, stderr=subprocess.STDOUT, timeout=CASE_TIMEOUT_SECONDS
        )
    log_text = log_path.read_text(encoding="utf-8", errors="replace")

    for source, destination in ((reports, archive / "query-audit"), (junit_dir, archive / "test-results")):
        if source.is_dir():
            shutil.copytree(source, destination)
    if not (archive / "query-audit").is_dir():
        (archive / "query-audit").mkdir()
    if not (archive / "test-results").is_dir():
        (archive / "test-results").mkdir()
    return result.returncode, log_text, archive


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Verify the published Spring Boot QueryAudit sample (exit 0 pass, 1 failure, 2 usage)."
    )
    parser.add_argument(
        "--verdict",
        type=Path,
        help="Write the JSON verdict here (default: inside the verification artifacts directory)",
    )
    return parser.parse_args()


def verify_unexpected_write(repository, artifact_root):
    code, log, archive = query_audit_run(
        repository, artifact_root, "unexpected-write", ["-PsampleExtraWrite=true"], [UNEXPECTED_WRITE]
    )
    require(code == 1, f"Expected Gradle exit 1, got {code}")
    expect_tests(
        archive / "test-results",
        BUDGET_CLASS,
        {
            "readPathDoesNotWrite()": (
                "failed",
                [
                    "QueryAudit: readPathDoesNotWrite() exceeded its query budget.",
                    "UPDATE: executed 1, expected at most 0.",
                ],
            )
        },
    )
    envelope = read_json(archive / "query-audit" / "report.json")
    require(envelope.get("outcome") == "FAIL", "Expected audit outcome FAIL")
    require(envelope.get("incompleteReasons") == [], "The audit must be complete")
    reports = envelope.get("reports")
    require(isinstance(reports, list) and len(reports) == 1, "Expected one audited test")
    report = reports[0]
    require(report.get("testId") == test_id(BUDGET_CLASS, "readPathDoesNotWrite()"), "Wrong audited test")
    require(report["summary"]["totalQueries"] == 2, "Expected the SELECT and the added UPDATE")
    require(query_counts(report) == Counter({"SELECT": 1, "UPDATE": 1}), "Expected one SELECT and one UPDATE")
    require(report["queryEvidence"]["status"] == "COMPLETE", "Query evidence must be complete")
    return "Gradle exit 1, budget failure names the UPDATE, audit FAIL"


def verify_extra_query(repository, artifact_root):
    code, log, archive = query_audit_run(
        repository,
        artifact_root,
        "extra-query",
        ["-PsampleExtraQuery=true"],
        [QUERY_BUDGET, CONTRACT],
    )
    require(code == 1, f"Expected Gradle exit 1, got {code}")
    expect_tests(
        archive / "test-results",
        BUDGET_CLASS,
        {
            "queryBudgetIsEnforced()": (
                "failed",
                [
                    "QueryAudit: queryBudgetIsEnforced() exceeded its query budget.",
                    "SELECT: executed 3, expected at most 2.",
                ],
            )
        },
    )
    expect_tests(
        archive / "test-results",
        CONTRACT_CLASS,
        {
            "orderDashboardQueryCountsStayWithinContract()": (
                "failed",
                [
                    "order-dashboard deviates from its recorded query contract",
                    "SELECT: contract 2, executed 3 (+1)",
                ],
            )
        },
    )
    envelope = read_json(archive / "query-audit" / "report.json")
    require(envelope.get("outcome") == "FAIL", "Expected audit outcome FAIL")
    reports = envelope.get("reports")
    require(isinstance(reports, list) and len(reports) == 1, "Expected one audited test")
    report = reports[0]
    require(report.get("testId") == test_id(BUDGET_CLASS, "queryBudgetIsEnforced()"), "Wrong audited test")
    require(report["summary"]["totalQueries"] == 3, "Expected three SELECTs")
    require(query_counts(report) == Counter({"SELECT": 3}), "Expected only SELECT statements")
    require(report["queryEvidence"]["status"] == "COMPLETE", "Query evidence must be complete")
    return "Gradle exit 1, budget and contract both name the extra SELECT, audit FAIL"


def verify_n_plus_one(repository, artifact_root):
    code, log, archive = query_audit_run(
        repository, artifact_root, "n-plus-one", ["-PsampleNPlusOne=true"], [N_PLUS_ONE]
    )
    require(code == 1, f"Expected Gradle exit 1, got {code}")
    expect_tests(
        archive / "test-results",
        FINDINGS_CLASS,
        {
            "nPlusOneIsCaught()": (
                "failed",
                [
                    "QueryAudit detected 1 issue(s) in nPlusOneIsCaught():",
                    "[ERROR] N+1 Query detected (table: customers)",
                ],
            )
        },
    )
    envelope = read_json(archive / "query-audit" / "report.json")
    require(envelope.get("outcome") == "FAIL", "Expected audit outcome FAIL")
    reports = envelope.get("reports")
    require(isinstance(reports, list) and len(reports) == 1, "Expected one audited test")
    report = reports[0]
    require(report.get("testId") == test_id(FINDINGS_CLASS, "nPlusOneIsCaught()"), "Wrong audited test")
    confirmed = report.get("confirmedIssues")
    require(
        isinstance(confirmed, list) and len(confirmed) == 1,
        "Expected one confirmed N+1 finding",
    )
    finding = confirmed[0]
    require(finding.get("type") == "n-plus-one", "Expected a n-plus-one finding")
    require(finding.get("severity") == "ERROR" and finding.get("table") == "customers", "Wrong N+1 finding")
    require(report["summary"]["totalQueries"] == 5, "Expected one order SELECT and four lazy customer SELECTs")
    require(report["queryEvidence"]["status"] == "COMPLETE", "Query evidence must be complete")
    return "Gradle exit 1, N+1 finding on customers, audit FAIL"


def verify_missing_index(repository, artifact_root):
    code, log, archive = query_audit_run(
        repository, artifact_root, "missing-index", ["-PsampleMissingIndex=true"], [MISSING_INDEX]
    )
    require(code == 1, f"Expected Gradle exit 1, got {code}")
    expect_tests(
        archive / "test-results",
        FINDINGS_CLASS,
        {
            "missingIndexIsCaught()": (
                "failed",
                [
                    "QueryAudit detected 1 issue(s) in missingIndexIsCaught():",
                    "[ERROR] Missing index on WHERE column (table: orders)",
                    "ordersByReference",
                ],
            )
        },
    )
    envelope = read_json(archive / "query-audit" / "report.json")
    require(envelope.get("outcome") == "FAIL", "Expected audit outcome FAIL")
    reports = envelope.get("reports")
    require(isinstance(reports, list) and len(reports) == 1, "Expected one audited test")
    report = reports[0]
    require(report.get("testId") == test_id(FINDINGS_CLASS, "missingIndexIsCaught()"), "Wrong audited test")
    confirmed = report.get("confirmedIssues")
    require(
        isinstance(confirmed, list) and len(confirmed) == 1,
        "Expected one confirmed missing-index finding",
    )
    finding = confirmed[0]
    require(finding.get("type") == "missing-where-index", "Expected a missing-where-index finding")
    require(
        finding.get("severity") == "ERROR"
        and finding.get("table") == "orders"
        and finding.get("column") == "reference",
        "Wrong missing-index finding",
    )
    require(report["queryEvidence"]["status"] == "COMPLETE", "Query evidence must be complete")
    return "Gradle exit 1, missing-where-index finding on orders.reference, audit FAIL"


def verify_passing_suite(junit_dir):
    expect_tests(
        junit_dir,
        FINDINGS_CLASS,
        {"nPlusOneIsCaught()": ("passed", []), "missingIndexIsCaught()": ("passed", [])},
    )
    expect_tests(
        junit_dir,
        BUDGET_CLASS,
        {"queryBudgetIsEnforced()": ("passed", []), "readPathDoesNotWrite()": ("passed", [])},
    )
    expect_tests(
        junit_dir,
        CONTRACT_CLASS,
        {"orderDashboardQueryCountsStayWithinContract()": ("passed", [])},
    )


def verify_passing_json(repository, artifact_root):
    code, log, archive = query_audit_run(
        repository, artifact_root, "passing-json", ["-PsampleReportFormat=json"]
    )
    require(code == 0, f"Expected Gradle exit 0, got {code}")
    verify_passing_suite(archive / "test-results")
    require("[QueryAudit] outcome: PASS" in log, "Console output must end with outcome PASS")
    require(not (archive / "query-audit" / "index.html").exists(), "JSON format must not write index.html")
    envelope = read_json(archive / "query-audit" / "report.json")
    require(envelope.get("schemaVersion") == "1.7.0", "Expected report schema 1.7.0")
    require(envelope.get("outcome") == "PASS", "Expected audit outcome PASS")
    require(envelope.get("incompleteReasons") == [], "The audit must be complete")
    reports = envelope.get("reports")
    require(isinstance(reports, list) and len(reports) == 4, "Expected four audited tests")
    by_id = {report.get("testId"): report for report in reports}
    expected = {
        test_id(FINDINGS_CLASS, "nPlusOneIsCaught()"): 1,
        test_id(FINDINGS_CLASS, "missingIndexIsCaught()"): 1,
        test_id(BUDGET_CLASS, "queryBudgetIsEnforced()"): 2,
        test_id(BUDGET_CLASS, "readPathDoesNotWrite()"): 1,
    }
    require(set(by_id) == set(expected), "Unexpected audited test identities")
    inputs = envelope.get("comparisonInputs")
    require(isinstance(inputs, dict), "Missing comparison inputs")
    for identifier, total in expected.items():
        report = by_id[identifier]
        require(report["summary"]["totalQueries"] == total, f"Expected {total} captured queries in {identifier}")
        require(report["summary"]["confirmedIssues"] == 0, f"Unexpected confirmed findings in {identifier}")
        require(report["queryEvidence"]["status"] == "COMPLETE", f"Incomplete query evidence in {identifier}")
        require(
            inputs.get(identifier, {}).get("queryAuditVersion") == PUBLISHED_VERSION,
            f"{identifier} must consume published QueryAudit {PUBLISHED_VERSION}",
        )
    return "Gradle exit 0, five tests pass, console output and JSON PASS with four complete audits"


def verify_passing_html(repository, artifact_root):
    code, log, archive = query_audit_run(
        repository, artifact_root, "passing-html", ["-PsampleReportFormat=html"]
    )
    require(code == 0, f"Expected Gradle exit 0, got {code}")
    verify_passing_suite(archive / "test-results")
    require("[QueryAudit] outcome: PASS" in log, "Console output must end with outcome PASS")
    reports = archive / "query-audit"
    require((reports / "index.html").is_file(), "HTML format must write index.html")
    require(not (reports / "report.json").exists(), "HTML format must not write report.json")
    index = (reports / "index.html").read_text(encoding="utf-8", errors="replace")
    require("PASS" in index, "HTML index must show the PASS outcome")
    for page in ("OrderFindingsTest.html", "OrderBudgetTest.html"):
        require((reports / page).is_file(), f"Missing HTML class page {page}")
        require((reports / page).stat().st_size > 0, f"Empty HTML class page {page}")
        require(page in index, f"HTML index does not link to {page}")
    return "Gradle exit 0, five tests pass, console output and HTML index PASS"


CASES = [
    ("unexpected-write", verify_unexpected_write),
    ("extra-query", verify_extra_query),
    ("n-plus-one", verify_n_plus_one),
    ("missing-index", verify_missing_index),
    ("passing-json", verify_passing_json),
    ("passing-html", verify_passing_html),
]


def main():
    args = parse_arguments()
    repository = Path(__file__).resolve().parents[2]
    sample = repository / "examples" / "spring-boot-audit"
    if not (sample / "build.gradle").is_file():
        print(f"Sample project not found: {sample}", file=sys.stderr)
        return 2
    artifact_root = sample / "build" / "reports" / "spring-boot-audit-verification"
    verdict_path = args.verdict or artifact_root / "verdict.json"
    shutil.rmtree(artifact_root, ignore_errors=True)

    results = []
    for name, verify in CASES:
        try:
            detail = verify(repository, artifact_root)
            results.append({"name": name, "verified": True, "detail": detail})
            print(f"Verified {name}: {detail}", flush=True)
        except (VerificationError, OSError, ValueError, KeyError, ET.ParseError, subprocess.TimeoutExpired) as error:
            results.append({"name": name, "verified": False, "detail": str(error)})
            print(f"FAILED {name}: {error}", file=sys.stderr)
            archive = artifact_root / name
            log = archive / "gradle.log"
            if log.is_file():
                print((archive / "gradle.log").read_text(encoding="utf-8", errors="replace")[-8000:], file=sys.stderr)

    passed = all(result["verified"] for result in results)
    verdict = {
        "status": "PASS" if passed else "FAIL",
        "exitCode": 0 if passed else 1,
        "publishedVersion": PUBLISHED_VERSION,
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "artifactsDir": str(artifact_root),
        "cases": results,
    }
    verdict_path.parent.mkdir(parents=True, exist_ok=True)
    verdict_path.write_text(json.dumps(verdict, indent=2) + "\n", encoding="utf-8")
    print(f"Verdict: {verdict['status']} ({verdict_path})")
    if passed:
        print(
            f"Published QueryAudit {PUBLISHED_VERSION}: Spring Boot, JPA, and Testcontainers sample verified"
        )
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
