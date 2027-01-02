---
title: Compared with other tools
description: Common ground, differences, and gaps between QueryAudit and other query-testing tools.
---

# Compared with Other Tools

Several query-testing tools check SQL from tests, and some overlap with QueryAudit. This page
summarizes the common ground, what QueryAudit adds, and what other tools provide that QueryAudit
does not. It reflects the tools' published documentation; check each project for its current
features and supported test frameworks.

## Common ground

| Capability | Also available in |
|---|---|
| Per-type count assertions | QuickPerf, Hypersistence Utils, query-counter, hibernate-query-asserts |
| "Same SELECT, different values" N+1 checks | query-counter, QueryGuard |
| DataSource-proxy capture with Spring Boot auto-configuration | Other proxy-based test tools |

## Where QueryAudit differs

| Capability | QueryAudit approach |
|---|---|
| Call-site N+1 grouping | Groups repeated statements by query shape and call site, the approach Prosopite uses in Ruby. See [N+1 detection](../detections/n-plus-one.md). |
| Contract files reviewed as a diff | Snapshot contracts record per-test counts and are reviewed in the pull request diff, with request, job, and journey scopes. See [contracts](contracts.md). |
| Run verdict with comparison evidence | Reports `PASS`, `FAIL`, or `INCONCLUSIVE` with comparison inputs, expected-test coverage, and stable finding IDs. See [comparison inputs](comparison-inputs.md) and [expected-test coverage](audit-coverage.md). |

## Gaps in QueryAudit

The following capabilities are available in other query-testing tools but not in QueryAudit:

| Capability | QueryAudit status |
|---|---|
| Per-table counts | Not provided |
| Time budgets | Not provided |
| Connection-leak checks | Not provided |
| JUnit 4 and TestNG | JUnit 5 only |
| Runtime or production modes | Test runtime only |
| Hibernate entity and second-level cache counts | Not provided |

## Related pages

- [Coming from QuickPerf](coming-from-quickperf.md) maps existing QuickPerf assertions to QueryAudit workflows.
- [Limitations](limitations.md) lists the boundaries of QueryAudit's capture and detection.
