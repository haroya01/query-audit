# Contributing to QueryAudit

Thank you for considering contributing to QueryAudit! Whether it's a bug report, new detector, documentation fix, or feature request, every contribution is welcome.

---

## Table of Contents

- [Code of Conduct](#code-of-conduct)
- [Issue-First Policy](#issue-first-policy)
- [AI Assistance and Automated Contributions](#ai-assistance-and-automated-contributions)
- [How to Report a Bug](#how-to-report-a-bug)
- [How to Suggest a Feature](#how-to-suggest-a-feature)
- [Development Setup](#development-setup)
- [Building and Testing](#building-and-testing)
- [Project Structure](#project-structure)
- [Adding a New Detector](#adding-a-new-detector)
- [Adding a New Database](#adding-a-new-database)
- [SQL Parser Usage](#sql-parser-usage)
- [Coding Conventions](#coding-conventions)
- [Commit Message Guidelines](#commit-message-guidelines)
- [Pull Request Process](#pull-request-process)
- [Documentation and Translations](#documentation-and-translations)
- [Good First Issues](#good-first-issues)
- [License](#license)

---

## Code of Conduct

This project follows the [Contributor Covenant Code of Conduct](https://www.contributor-covenant.org/version/2/1/code_of_conduct/).
Please be respectful and constructive in all interactions.

---

## How to Report a Bug

1. Check [existing issues](https://github.com/haroya01/query-audit/issues) to avoid duplicates.
2. Open a new issue using the **Bug Report** template.
3. Include:
   - QueryAudit version
   - Java version and database type (MySQL / PostgreSQL)
   - The SQL query that triggered the issue
   - Expected vs actual behavior
   - **If it's a false positive**: include why the query is correct and should not be flagged.

> **False positive reports are especially valuable.** Reducing false positives is our top priority.

---

## Issue-First Policy

**All contributions require a pre-approved issue.**

1. Open a [GitHub Issue](https://github.com/haroya01/query-audit/issues) describing your proposed change.
2. Wait for a maintainer to approve the issue (labeled `approved`).
3. Only then, fork the repository and submit a PR referencing the approved issue.

> **PRs without an approved issue will be automatically closed.**
> This policy helps us manage contributions effectively and avoid duplicate or unwanted work.

---

## AI Assistance and Automated Contributions

This section applies to pull requests from external contributors, meaning anyone who is not a
maintainer of this repository.

We ask for help from people who have taken the time to understand QueryAudit. You do not need to
know the whole codebase, and first-time contributors are welcome. You do need to understand the
issue you picked and the change you are proposing.

You may use AI tools, under three conditions:

1. **Say so in the PR.** Name the tool and what you used it for.
2. **Report only what you ran.** List the commands you ran yourself and their results. If you
   skipped a check, leave its box unchecked and say why.
3. **Answer review questions yourself.** You should be able to explain why the change is correct
   and what it affects.

We do not accept automated or indiscriminate contributions. We may close a PR without a full
review when:

- it was opened by a bot or an unattended agent that the maintainers did not set up;
- it does not do what its linked issue asks for;
- it claims checks that were not run;
- its author cannot explain the change.

---

## How to Suggest a Feature

1. Open a [GitHub Issue](https://github.com/haroya01/query-audit/issues) **before writing code**.
2. Describe the use case, not just the solution.
3. For new detection rules, include:
   - Example SQL that should be detected
   - Example SQL that should NOT be detected (false positive cases)
   - Why this pattern is problematic

---

## Development Setup

### Prerequisites

- **JDK 17** or later
- **Docker** (for integration tests using Testcontainers)
- **Git**

### Clone and Build

```bash
git clone https://github.com/haroya01/query-audit.git
cd query-audit
./gradlew build
```

### IDE Setup

| IDE | How to import |
|-----|--------------|
| **IntelliJ IDEA** | File > Open > select root `build.gradle` |
| **VS Code** | Open folder + install Java Extension Pack |
| **Eclipse** | Import > Gradle > Existing Gradle Project |

---

## Building and Testing

```bash
# Full build (compile + test)
./gradlew build

# Unit tests only
./gradlew test

# Single module
./gradlew :query-audit-core:test
./gradlew :query-audit-mysql:test
./gradlew :query-audit-postgresql:test

# Integration tests (requires Docker)
./gradlew integrationTest

# Mutation testing (70% threshold)
./gradlew :query-audit-core:pitest

# Code formatting
./gradlew spotlessApply
```

CI also verifies the published core JAR and POM with a separate consumer build. The consumer
declares only `query-audit-core`; JSqlParser must arrive through the published runtime dependency.
Run the same check locally with:

```bash
./gradlew :query-audit-core:publishMavenPublicationToConsumerTestRepository
./gradlew -p query-audit-core/src/consumerTest run
```

The temporary Maven repository stays under `query-audit-core/build`. It needs no signing key;
Maven Central publications still require signing.

### Test Categories

| Test | Purpose |
|------|---------|
| `*DetectorTest` | Per-detector true positive + false positive cases |
| `FalsePositiveFixTest` | Regression tests for fixed false positives |
| `AdversarialFalsePositiveTest` | Edge-case false positive prevention |
| `OpenSourceCorpusTest` | Real-world queries from PetClinic, JHipster, Keycloak |
| `RealWorldCorpusBenchmarkTest` | Precision metrics measurement |

---

## Project Structure

```
query-audit/
├── query-audit-core/                Core analysis engine
│   └── io/queryaudit/core/
│       ├── detector/                DetectionRule implementations
│       ├── parser/                  SqlParser & EnhancedSqlParser
│       ├── model/                   Issue, QueryRecord, Severity, IssueType
│       ├── config/                  QueryAuditConfig
│       └── reporter/               Console, JSON, HTML reporters
│
├── query-audit-mysql/               MySQL index metadata + EXPLAIN
├── query-audit-postgresql/          PostgreSQL index metadata + EXPLAIN
├── query-audit-junit5/              JUnit 5 extension (@QueryAudit)
└── query-audit-spring-boot-starter/ Spring Boot auto-configuration
```

---

## Adding a New Detector

This is the most common type of contribution. Follow these steps:

### 1. Create the detector

Create a class in `query-audit-core/src/main/java/io/queryaudit/core/detector/`:

```java
package io.queryaudit.core.detector;

import io.queryaudit.core.model.*;
import java.util.*;

public class MyNewDetector implements DetectionRule {

    @Override
    public List<Issue> evaluate(List<QueryRecord> queries, IndexMetadata indexMetadata) {
        List<Issue> issues = new ArrayList<>();

        for (QueryRecord query : queries) {
            String sql = query.normalizedSql();

            if (detectsProblem(sql)) {
                issues.add(new Issue(
                    IssueType.MY_NEW_ISSUE,
                    Severity.WARNING,
                    sql,
                    "table_name",
                    "column_name",
                    "Explanation of the problem",
                    "Suggested fix"
                ));
            }
        }
        return issues;
    }
}
```

### 2. Add an IssueType

In `IssueType.java`:

```java
MY_NEW_ISSUE("my-new-issue", "Description of the issue", WARNING),
```

### 3. Register the detector

In `DetectionRuleRegistry.createBuiltInRules()`:

```java
rules.add(new MyNewDetector());
```

### 4. Write tests

Every detector **must** have both types of tests:

```java
// True positive: should detect
@Test
void shouldDetectProblem() {
    List<QueryRecord> queries = List.of(queryRecord("SELECT ..."));
    List<Issue> issues = detector.evaluate(queries, emptyMetadata);
    assertThat(issues).hasSize(1);
}

// False positive: should NOT detect
@Test
void shouldNotFlagNormalQuery() {
    List<QueryRecord> queries = List.of(queryRecord("SELECT ..."));
    List<Issue> issues = detector.evaluate(queries, emptyMetadata);
    assertThat(issues).isEmpty();
}
```

> **Naming convention**: Use `shouldDetect*` for true positives, `shouldNotFlag*` for false positives.

### 5. Verify false positive suites pass

```bash
./gradlew :query-audit-core:test --tests "*FalsePositive*"
./gradlew :query-audit-core:test --tests "*OpenSourceCorpus*"
```

> **Important**: If your detector triggers false positives on real-world queries,
> narrow the detection conditions or downgrade severity to `INFO`.

---

## Adding a New Database

To add support for a new database (e.g., Oracle, SQL Server):

1. Create a new module: `query-audit-<database>`
2. Implement `IndexMetadataProvider` using the database's system catalogs
3. Implement `ExplainAnalyzer` for the database's EXPLAIN format
4. Register via `META-INF/services` (Java SPI)
5. Add integration tests using Testcontainers

See [Adding Database Support](docs/architecture/new-database.md) for the full guide.

---

## SQL Parser Usage

The project has two parser classes:

| Parser | Backed by | Use when |
|--------|-----------|----------|
| `SqlParser` | Regex | Simple pattern checks (`isSelectQuery`, `hasWhereClause`, `hasSelectAll`) |
| `EnhancedSqlParser` | JSQLParser | Structural extraction (`extractWhereColumns`, `extractTableNames`, `extractJoinColumns`) |

`EnhancedSqlParser` falls back to `SqlParser` automatically when JSQLParser fails to parse.

---

## Coding Conventions

- **Detectors are stateless** — no mutable instance fields
- Use `query.normalizedSql()` for deduplication
- Use `SqlParser` static methods for SQL analysis
- Follow [Google Java Format](https://github.com/google/google-java-format) — run `./gradlew spotlessApply`
- Write Javadoc for all public classes and methods
- Prefer records and immutable collections (`List.of()`, `Map.of()`)
- Keep methods small and focused

---

## Commit Message Guidelines

We use [Conventional Commits](https://www.conventionalcommits.org/) for automated versioning and changelog generation.

### Format

```
<type>(<scope>): <short description>

[optional body]

[optional footer]
```

### Types

| Type | Description | Version bump |
|------|------------|-------------|
| `feat` | New feature | minor |
| `fix` | Bug fix | patch |
| `perf` | Performance improvement | patch |
| `docs` | Documentation only | none |
| `test` | Adding/updating tests | none |
| `refactor` | Code change (no feature/fix) | none |
| `ci` | CI/CD changes | none |
| `chore` | Maintenance | none |

### Scopes

`core`, `junit5`, `mysql`, `postgresql`, `spring-boot`

### Examples

```
feat(core): add composite index leading column detection
fix(mysql): handle empty SHOW INDEX result for views
test(core): add false positive tests for WhereFunctionDetector
docs: update installation guide for PostgreSQL
```

### Breaking Changes

Add a `BREAKING CHANGE:` footer for major version bumps:

```
feat(core): change DetectionRule return type to Stream

BREAKING CHANGE: DetectionRule.evaluate() now returns Stream<Issue> instead of List<Issue>
```

---

## Pull Request Process

> **Reminder**: You must have an approved issue before opening a PR. See [Issue-First Policy](#issue-first-policy).

1. **Fork** the repository and create a branch from `main`:
   ```bash
   git checkout -b feat/my-feature
   ```

2. **Make changes** with tests. Before submitting:
   ```bash
   ./gradlew build          # Full build passes
   ./gradlew spotlessApply  # Code is formatted
   ```

3. **Open a PR** against `main` with:
   - Clear description of what and why
   - Link to the approved issue (required, e.g., `Closes #123`)
   - The commands you ran and their results
   - For external contributors, any AI assistance you used (see [the policy](#ai-assistance-and-automated-contributions))

4. **CI must pass** — Java 17 and 21 matrix build.

5. **Address review feedback** — push additional commits, don't force-push during review.

6. A maintainer will merge once approved.

### PR Checklist

- [ ] `./gradlew build` passes
- [ ] New code has tests (both true positive and false positive)
- [ ] False positive test suites still pass
- [ ] Commit messages follow conventional commits format
- [ ] Javadoc added for new public APIs
- [ ] Documentation updated if user-facing behavior changed
- [ ] External contributors: AI assistance disclosed, if any

---

## Release Publication and Retries

Release Please creates the version commit and GitHub release. The Release workflow resolves that
release tag to a commit and publishes that exact source. Before publishing, it checks that the tag,
`gradle.properties`, and `.release-please-manifest.json` agree on the version.

To retry a failed Maven Central publication, run the **Release** workflow from `main` and supply
the existing published tag in `release_tag`:

```bash
gh workflow run release-please.yml --ref main -f release_tag=v0.7.1
```

This retries the tag's source; it does not publish the selected branch, create a release, or change
the version. Missing tags, draft releases, and mismatched versions are rejected. Never move a
release tag to retry publication. The job summary records the validated version and commit.

The validation script is loaded from protected `main`, so retries also work for older releases
that predate the script. Its tests run in the required Java build jobs and can be run locally:

```bash
python3 -m unittest discover -s .github/scripts/tests -v
```

The tests cover dispatch from another branch, rejected branch names and missing releases,
incorrect checkout commits, and tag/version mismatches. A failed validation emits no version
output for the publication summary, and the publish step runs only after validation succeeds.

The publication job uses the `maven-central` environment. Configure this environment before
publishing:

1. In repository **Settings → Environments**, create `maven-central` and choose **Selected branches
   and tags**. Add one **branch** rule for `main`; do not add tag patterns or a wildcard.
2. Add `MAVEN_CENTRAL_USERNAME`, `MAVEN_CENTRAL_PASSWORD`, `GPG_SIGNING_KEY`, and
   `GPG_SIGNING_PASSWORD` as environment secrets, using the original values from your secret store.
   GitHub cannot reveal existing secret values for copying.
3. Verify that all four environment secret names are present, then remove their repository-level
   copies. Leave `RELEASE_PLEASE_TOKEN` in its existing scope; it is not a publication credential.

GitHub executes the workflow revision selected at dispatch time. Old branches can still contain an
older workflow that does not name this environment. Keeping repository-level publication secrets
would let those workflows bypass the environment restriction. Creating the environment alone is
therefore insufficient: finish the credential migration before releasing. No release should be
dispatched just to test the setup; inspect the environment's branch policy and secret names instead.

The environment permits the workflow from `main`; the validated release tag still determines the
source checked out for publication. See GitHub's [environment configuration guide](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments)
for the repository settings.

---

## Documentation and Translations

The documentation site is built with MkDocs Material from `docs/`. English pages are the source.
Korean translations of the entry pages sit next to them with a `.ko.md` suffix, for example
`docs/guide/contracts.ko.md`. Under `/ko/`, a page without a translation falls back to English.

Build the site with the pinned toolchain:

```bash
python3 -m pip install -r docs/requirements.txt
mkdocs build --strict
```

Each Korean page records `source_digest`, the first 12 hexadecimal characters of the SHA-256 of
the English page it translates. When the English page changes, the Korean page shows a notice that
the translation is older than the source. After you update a translation, refresh the digest:

```bash
shasum -a 256 docs/guide/contracts.md | cut -c1-12
```

Keep heading IDs identical to the English page with `{#id}` so that links and anchors work in both
languages. An English change does not have to update its translation in the same pull request; the
notice tells readers which page is behind.

---

## Good First Issues

Look for issues labeled [`good first issue`](https://github.com/haroya01/query-audit/labels/good%20first%20issue). Great starting points:

- Adding false positive test cases for existing detectors
- Improving detection messages and suggestions
- Documentation improvements
- Adding edge-case tests for known problematic detectors

---

## License

By contributing, you agree that your contributions will be licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
