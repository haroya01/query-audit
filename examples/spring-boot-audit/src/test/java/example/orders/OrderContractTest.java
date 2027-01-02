package example.orders;

import static org.assertj.core.api.Assertions.assertThat;

import io.queryaudit.core.contract.QueryContractScope;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Contract example. The {@code order-dashboard} contract in
 * {@code src/test/resources/query-contracts/orders.contracts} records two SELECTs. With {@code
 * -PsampleExtraQuery=true} the same request runs three SELECTs and fails with {@code SELECT:
 * contract 2, executed 3 (+1)}.
 */
class OrderContractTest extends PostgresSampleSupport {

  @Autowired private OrderService orderService;
  @Autowired private QueryContractScope contracts;

  @Test
  void orderDashboardQueryCountsStayWithinContract() throws Exception {
    OrderDashboard dashboard =
        SampleFlags.isSet(SampleFlags.EXTRA_QUERY)
            ? contracts.verify("order-dashboard", orderService::orderDashboardWithExtraCount)
            : contracts.verify("order-dashboard", orderService::orderDashboard);

    assertThat(dashboard.summaries()).hasSize(6);
    assertThat(dashboard.customerCount()).isEqualTo(4);
  }
}
