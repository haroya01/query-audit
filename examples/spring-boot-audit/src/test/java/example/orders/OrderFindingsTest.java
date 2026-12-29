package example.orders;

import static org.assertj.core.api.Assertions.assertThat;

import io.queryaudit.junit5.QueryAudit;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Detector examples. Each test runs the fixed path by default and fails when its Gradle switch
 * selects the broken path:
 *
 * <ul>
 *   <li>{@code -PsampleNPlusOne=true} fails with an N+1 finding on {@code customers}.
 *   <li>{@code -PsampleMissingIndex=true} fails with a missing index finding on {@code
 *       orders.reference}.
 * </ul>
 */
@QueryAudit
class OrderFindingsTest extends PostgresSampleSupport {

  @Autowired private OrderService orderService;

  @Test
  void nPlusOneIsCaught() {
    List<OrderSummary> summaries =
        SampleFlags.isSet(SampleFlags.N_PLUS_ONE)
            ? orderService.recentOrderSummariesBroken()
            : orderService.recentOrderSummaries();

    assertThat(summaries).hasSize(6);
    assertThat(summaries.get(0).customerName()).isEqualTo("Bob");
    assertThat(summaries.get(0).status()).isEqualTo("SHIPPED");
  }

  @Test
  void missingIndexIsCaught() {
    List<PurchaseOrder> found =
        SampleFlags.isSet(SampleFlags.MISSING_INDEX)
            ? orderService.ordersByReference("ORD-2026-0003")
            : orderService.ordersByCustomerEmail("alice@example.test");

    assertThat(found).isNotEmpty();
  }
}
