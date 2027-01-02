---
title: Coming from Hypersistence Utils
description: Map SQLStatementCountValidator exact count assertions to QueryAudit budgets and scoped contracts.
---

# Coming from Hypersistence Utils

Hypersistence Utils counts statements with `SQLStatementCountValidator` over datasource-proxy's
`QueryCountHolder`: call `reset()`, run the code, then assert counts such as
`assertSelectCount(n)` or `assertTotalCount(n)`. Its assertions are exact: a different recorded
count fails. QueryAudit can express the same checks as inline budgets or scoped contracts.

## Mapping

| Hypersistence Utils | QueryAudit equivalent | Bound |
|---|---|---|
| `assertSelectCount(n)` | `@ExpectQueries(select = n, exact = true)` (0.7.2+) | Exact SELECT count |
| `assertInsertCount(n)` | `@ExpectQueries(insert = n, exact = true)` (0.7.2+) | Exact INSERT count |
| `assertUpdateCount(n)` | `@ExpectQueries(update = n, exact = true)` (0.7.2+) | Exact UPDATE count |
| `assertDeleteCount(n)` | `@ExpectQueries(delete = n, exact = true)` (0.7.2+) | Exact DELETE count |
| `assertTotalCount(n)` | `@ExpectQueries(total = n, exact = true)` (0.7.2+) | Exact count of all captured statements |
| `reset()` before the work under test | `QueryContractScope.capture(...)` and `counts()` for direct assertions, or `verify(...)` / `open(...)` against a scoped contract | Exact for contract verification; the bound is whatever your own assertion checks for `counts()` |

All of the `@ExpectQueries` mappings count every captured statement in the test, including setup
and teardown SQL. A `QueryContractScope` count covers only the work wrapped by the scope. See
[choose your window](#choose-your-window) below.

## Exact counts and upper bounds

Hypersistence Utils `assert*Count(n)` methods compare for equality: fewer or more statements than
`n` both fail. QueryAudit budgets behave differently by default:

- `@ExpectQueries(select = 2)` is an **upper bound**. Zero, one, or two SELECTs pass, and a third
  fails. Attributes left at `-1` are not checked.
- `@ExpectQueries(select = 2, exact = true)` (0.7.2+) is an **exact count** for every declared
  attribute. One SELECT fails as well as three. See
  [exact counts](annotations.md#exact-counts).
- A scoped contract verified with `QueryContractScope.verify(...)` compares both directions against
  the counts recorded in the contract file: decreases fail too.

Because every declared attribute is checked, `@ExpectQueries(select = 2, exact = true)` maps
`assertSelectCount(2)` only when the other statement types are left undeclared. To reproduce a
series of Hypersistence Utils assertions, declare each count with `exact = true` or move the whole
profile into one scoped contract.

## Map a count assertion

A Hypersistence Utils test:

```java
import io.hypersistence.utils.jdbc.validator.SQLStatementCountValidator;

@Test
void placesOrder() {
    SQLStatementCountValidator.reset();
    orderService.placeOrder(request);
    SQLStatementCountValidator.assertSelectCount(2);
    SQLStatementCountValidator.assertInsertCount(1);
    SQLStatementCountValidator.assertUpdateCount(1);
    SQLStatementCountValidator.assertDeleteCount(0);
    SQLStatementCountValidator.assertTotalCount(4);
}
```

The same policy as a QueryAudit budget:

```java
import io.queryaudit.junit5.ExpectQueries;

@Test
@ExpectQueries(select = 2, insert = 1, update = 1, delete = 0, total = 4, exact = true)
void placesOrder() {
    orderService.placeOrder(request);
}
```

Drop `exact = true` where the Hypersistence Utils assertion itself was not the intent. For a read
path that must not write, `@ExpectQueries(update = 0, delete = 0, insert = 0)` already forbids the
write types; omitted attributes are not checked by either form. The Spring Boot starter wraps the
`DataSource` for you; without Spring, expose the instrumented `DataSource` as shown in
[plain JUnit 5](../getting-started/installation.md#plain-junit-5).

## Replace reset() with a scope

`@ExpectQueries` covers a whole test method. When setup or assertions must stay outside the counted
window, use `QueryContractScope` from `query-audit-core`. The Spring Boot starter provides a
`QueryContractScope` bean configured by `query-audit.contracts.path`:

```java
@SpringBootTest
class OrderServiceTest {
    @Autowired OrderService orderService;
    @Autowired QueryContractScope contracts;

    @Test
    void placesOrder() throws Exception {
        CapturedQueries<Receipt> captured = contracts.capture("place-order", () -> orderService.placeOrder(request));

        assertThat(captured.counts().selectCount()).isEqualTo(2);
        assertThat(captured.counts().insertCount()).isEqualTo(1);
        assertThat(captured.counts().totalCount()).isEqualTo(4);

        // Or compare against the reviewed contract file instead of inline assertions:
        contracts.verify(captured);
    }
}
```

`capture(...)` returns the work's result together with its `queries()` and `counts()`. The
`QueryCounts` accessors are `selectCount()`, `insertCount()`, `updateCount()`, `deleteCount()`, and
`totalCount()`. `verify(...)` compares the counts with the contract file and throws
`QueryContractViolation` when the entry is missing or any count differs in either direction. For a
single call that both captures and verifies, skip `capture` and call
`contracts.verify("place-order", () -> orderService.placeOrder(request))`. For several operations in
one window use `try (var window = contracts.open("order-journey")) { ... }`; the counts are verified
when the block closes.

A scoped contract is one line in the contract file:

```text
@junit | place-order | 2 | 1 | 1 | 0 | 4
```

Record it once, then commit the file:

```bash
# Maven and direct system property
mvn test -DqueryAudit.contracts.record=true

# Gradle with the Test.systemProperty bridge
./gradlew test -PqueryAudit.contracts.record=true
```

Without Spring, create the scope with `QueryContractScope.of(interceptor, path)` using the
`QueryInterceptor` attached to your instrumented `DataSource`. See
[contract a request or job](contracts.md#contract-a-request-or-job) for the scope API and its
concurrency rules.

## Choose your window

The three tools count different spans:

- **Hypersistence Utils** records every statement on the datasource-proxy from `reset()` until the
  assertions run.
- **`@ExpectQueries` budgets** count all SQL captured for the test method, including `@BeforeEach`
  and `@AfterEach` SQL. A fixture prepared inside that lifecycle needs room in the budget. Rule
  findings, by contrast, analyze test-body SQL by default; `@QueryAudit(includeSetupQueries = true)`
  opts them into lifecycle SQL.
- **`QueryContractScope`** counts only the work wrapped by `capture(...)`, `verify(...)`, or
  `open(...)`. Code before or after the scope, including setup and assertions, is not counted.

Run scoped contracts sequentially against an isolated database and keep schedulers off, as noted in
the [contracts guide](contracts.md#contract-a-request-or-job).

## Migrate one test first

1. Follow the [quick start](../getting-started/quickstart.md) to add QueryAudit and verify one
   captured query. Keep the datasource setup from
   [installation](../getting-started/installation.md): stop relying on the `QueryCountHolder` window
   for that test rather than running both libraries on the same test.
2. Start with `@EnableQueryInspector`, compare the reported query count with the work performed,
   then add `@ExpectQueries(..., exact = true)` or a scoped contract and verify that an intentional
   failure reports the expected statement type and count.
3. Keep the ordinary result assertions. Counts do not check returned rows or SQL text, and
   `@ExpectQueries` takes precedence over a recorded contract for the same test method.

## Related

- [Annotations](annotations.md#expectqueries) and [exact counts](annotations.md#exact-counts)
- [Query contracts](contracts.md#contract-a-request-or-job)
- [Spring Boot setup](../getting-started/spring-boot.md)
- [Reports](reports.md) for the failure output and JSON evidence
