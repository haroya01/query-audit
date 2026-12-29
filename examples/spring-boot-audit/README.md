# Runnable Spring Boot sample: catch N+1, missing index, extra query, and write on a read path

A small Spring Boot 3.4 + Spring Data JPA application backed by PostgreSQL 16 in a Testcontainers
container. It consumes the published QueryAudit `0.7.2` Spring Boot starter and PostgreSQL module,
passes by default, and reproduces four intentional regressions on demand.

**Expected time:** about 10 to 15 minutes on a machine with a warm Gradle cache and a pulled
`postgres:16-alpine` image. Add a few minutes for the first dependency and image downloads.

## Prerequisites

- Java 17 or later (`java -version`)
- Docker, running (`docker info`)
- Git
- Python 3.9 or later for the verification script

The Gradle wrapper downloads Gradle 8.12, so no separate Gradle installation is needed.

## What is in the sample

| Path | Role |
| --- | --- |
| `src/main/java/example/orders/Customer.java`, `PurchaseOrder.java` | JPA entities. `customers.email` is unique (indexed); `orders.reference` is deliberately not indexed. |
| `src/main/java/example/orders/OrderService.java` | Fixed and broken read paths side by side. |
| `src/main/java/example/orders/SampleDataInitializer.java` | Seeds 4 customers and 6 orders at startup, outside every audit window. |
| `src/test/java/example/orders/OrderFindingsTest.java` | Detector examples under `@QueryAudit`: N+1 and missing index. |
| `src/test/java/example/orders/OrderBudgetTest.java` | Budget examples under `@EnableQueryInspector` + `@ExpectQueries`: query budget and unexpected write. |
| `src/test/java/example/orders/OrderContractTest.java` | Count contract example using `QueryContractScope`. |
| `src/test/resources/query-contracts/orders.contracts` | The recorded `order-dashboard` contract (2 SELECTs). |
| `src/test/resources/application.yml` | Hibernate schema, the `missing-where-index` rule, and the contracts directory. |

Each example has a fixed path (the default) and a broken path selected by a Gradle property, so
both states run the same test method and the default build stays green.

## 1. Run the passing suite

From the repository root:

```sh
./gradlew -p examples/spring-boot-audit test --rerun-tasks
```

The five tests pass. QueryAudit prints the console report for every audited test and ends with:

```text
[QueryAudit] 4 tests, 5 queries — all clean
[QueryAudit] outcome: PASS
```

The default format is JSON, so this run also writes
`examples/spring-boot-audit/build/reports/query-audit/report.json`.

## 2. Make each audit fail on purpose

From the repository root, with Docker running:

```sh
# N+1: one orders SELECT plus four lazy customer SELECTs
./gradlew -p examples/spring-boot-audit test -PsampleNPlusOne=true --rerun-tasks

# Missing index: filters on the unindexed orders.reference column
./gradlew -p examples/spring-boot-audit test -PsampleMissingIndex=true --rerun-tasks

# Query budget: the dashboard runs a redundant COUNT (three SELECTs instead of two)
./gradlew -p examples/spring-boot-audit test -PsampleExtraQuery=true --rerun-tasks

# Unexpected write: the read path also updates the row it reads
./gradlew -p examples/spring-boot-audit test -PsampleExtraWrite=true --rerun-tasks
```

**Each of these failures is expected.** The functional assertions still pass; the audit fails the
test. A compilation, Docker, or startup error does not verify anything.

| Switch | Expected failure | Fix shown in `OrderService` |
| --- | --- | --- |
| `-PsampleNPlusOne=true` | `QueryAudit detected 1 issue(s) in nPlusOneIsCaught():` · `[ERROR] N+1 Query detected (table: customers)` | `recentOrderSummaries()` uses one `join fetch` query (`recentOrderSummariesBroken()` loads each customer lazily). |
| `-PsampleMissingIndex=true` | `QueryAudit detected 1 issue(s) in missingIndexIsCaught():` · `[ERROR] Missing index on WHERE column (table: orders)` at `OrderService.ordersByReference` | `ordersByCustomerEmail()` filters on the indexed `customers.email` column. |
| `-PsampleExtraQuery=true` | `SELECT: executed 3, expected at most 2.` and, from the contract test, `SELECT: contract 2, executed 3 (+1)` | `orderDashboard()` takes the order count from the loaded summaries (`orderDashboardWithExtraCount()` adds `orders.count()`). |
| `-PsampleExtraWrite=true` | `UPDATE: executed 1, expected at most 0.` | `readOrderStatus()` only reads (`readOrderStatusAndMarkViewed()` marks the row viewed, which Hibernate flushes as an UPDATE). |

The budget failure looks like this:

```text
QueryAudit: queryBudgetIsEnforced() exceeded its query budget.
SELECT: executed 3, expected at most 2.
```

The contract failure names the contract file, the delta, and the statements that grew:

```text
QueryAudit: order-dashboard deviates from its recorded query contract (src/test/resources/query-contracts/orders.contracts).
  SELECT: contract 2, executed 3 (+1)
```

## 3. Read the console, JSON, and HTML reports

Every run prints the console report and the suite outcome. The suite artifact written beside it is
selected by `-PsampleReportFormat` (`json` by default):

```sh
# JSON: build/reports/query-audit/report.json
./gradlew -p examples/spring-boot-audit test -PsampleReportFormat=json --rerun-tasks

# HTML: build/reports/query-audit/index.html plus one page per audited test class
./gradlew -p examples/spring-boot-audit test -PsampleReportFormat=html --rerun-tasks
```

The JSON envelope carries `outcome` (`PASS`, `FAIL`, `INCONCLUSIVE`), `incompleteReasons`, and one
entry per audited test with `testId`, `summary`, `confirmedIssues`, and `queries` (redacted SQL and
application call sites). For the unexpected-write run, for example:

```sh
jq '{outcome, reports: [.reports[] | {testId, totalQueries: .summary.totalQueries, sql: [.queries[].sql]}]}' \
  examples/spring-boot-audit/build/reports/query-audit/report.json
```

The HTML report opens with the same outcome and lists each audited test with findings, fixes, and
the query timeline. Open `build/reports/query-audit/index.html` in a browser. Automatic opening is
disabled in `application.yml` so command-line and CI runs stay quiet.

## 4. Update the contract after an intended change

`OrderContractTest` wraps the same `orderDashboard()` call in `QueryContractScope`. The repository
ships the recorded contract line:

```text
@junit | order-dashboard | 2 | 0 | 0 | 0 | 2
```

When a query change is intended, re-record the file and review its diff in the pull request:

```sh
./gradlew -p examples/spring-boot-audit test -PqueryAudit.contracts.record=true --rerun-tasks
git diff -- examples/spring-boot-audit/src/test/resources/query-contracts/orders.contracts
```

Without re-recording, any count change, up or down, fails the test.

## 5. Verify every scenario with one command

```sh
python3 .github/scripts/verify_spring_boot_audit.py
```

The script runs the four expected failures and the passing suite in both JSON and HTML formats. It
checks the Gradle exit code, the JUnit XML result and message, the audit outcome, finding details,
captured statement counts, and report artifacts for each case. Outputs are archived under
`examples/spring-boot-audit/build/reports/spring-boot-audit-verification/<case>/` (`gradle.log`,
JUnit XML, and the JSON or HTML report).

| Exit code | Meaning |
| --- | --- |
| `0` | Every scenario matched its expected result and artifacts. |
| `1` | A scenario did not match: wrong exit code, missing or unexpected test failure, or report evidence differs. |
| `2` | Usage or configuration error, such as an unknown option or a missing sample project. |

The script also writes `verdict.json` inside the verification directory, or to `--verdict <path>`:

```json
{
  "status": "PASS",
  "exitCode": 0,
  "publishedVersion": "0.7.2",
  "cases": [
    {"name": "unexpected-write", "verified": true, "detail": "Gradle exit 1, budget failure names the UPDATE, audit FAIL"}
  ]
}
```

## 6. Use it with a coding agent and CI

A coding agent may run the verifier locally and read the verdict file to decide whether its change
is complete:

```sh
python3 .github/scripts/verify_spring_boot_audit.py --verdict build/agent/query-audit-verdict.json
```

Treat that local verdict as advisory only. The independent `spring-boot-audit` job in
`.github/workflows/ci.yml` reruns the same script in a fresh checkout with its own PostgreSQL
container before a change can be accepted. The agent's report is never the gate; the CI rerun is.

## Apply it to your project

- [Spring Boot read-path policy](../../docs/getting-started/spring-boot.md)
- [Installation](../../docs/getting-started/installation.md)
- [Query contracts](../../docs/guide/contracts.md)
- [Reports](../../docs/guide/reports.md)

This standalone project consumes the published QueryAudit `0.7.2` artifacts and Testcontainers
`1.21.4`, independently of the repository's source build. When the sample is updated to a new
release, change the versions in `build.gradle` and `PUBLISHED_VERSION` in
`.github/scripts/verify_spring_boot_audit.py` together, then rerun the verifier.
