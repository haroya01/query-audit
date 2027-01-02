package example.orders;

import static org.assertj.core.api.Assertions.assertThat;

import io.queryaudit.junit5.EnableQueryInspector;
import io.queryaudit.junit5.ExpectQueries;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Budget examples. Each test runs the fixed path by default and fails when its Gradle switch
 * selects the broken path:
 *
 * <ul>
 *   <li>{@code -PsampleExtraQuery=true} fails with {@code SELECT: executed 3, expected at most 2.}
 *   <li>{@code -PsampleExtraWrite=true} fails with {@code UPDATE: executed 1, expected at most 0.}
 * </ul>
 */
@EnableQueryInspector
class OrderBudgetTest extends PostgresSampleSupport {

  @Autowired private OrderService orderService;

  @Test
  @ExpectQueries(select = 2, insert = 0, update = 0, delete = 0)
  void queryBudgetIsEnforced() {
    OrderDashboard dashboard =
        SampleFlags.isSet(SampleFlags.EXTRA_QUERY)
            ? orderService.orderDashboardWithExtraCount()
            : orderService.orderDashboard();

    assertThat(dashboard.summaries()).hasSize(6);
    assertThat(dashboard.customerCount()).isEqualTo(4);
    assertThat(dashboard.orderCount()).isEqualTo(6);
  }

  @Test
  @ExpectQueries(select = 1, insert = 0, update = 0, delete = 0)
  void readPathDoesNotWrite() {
    String status =
        SampleFlags.isSet(SampleFlags.EXTRA_WRITE)
            ? orderService.readOrderStatusAndMarkViewed(1L)
            : orderService.readOrderStatus(1L);

    assertThat(status).isNotBlank();
  }
}
