package example.orders;

import java.time.LocalDateTime;
import java.util.List;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

  private final PurchaseOrderRepository orders;
  private final CustomerRepository customers;

  public OrderService(PurchaseOrderRepository orders, CustomerRepository customers) {
    this.orders = orders;
    this.customers = customers;
  }

  /** Broken read path: one SELECT per distinct customer while mapping the orders. */
  @Transactional(readOnly = true)
  public List<OrderSummary> recentOrderSummariesBroken() {
    return orders.findAllByOrderByCreatedAtDesc().stream().map(this::toSummary).toList();
  }

  /** Fixed read path: one JOIN FETCH query loads the orders and their customers. */
  @Transactional(readOnly = true)
  public List<OrderSummary> recentOrderSummaries() {
    return orders.findAllWithCustomer().stream().map(this::toSummary).toList();
  }

  /** Broken lookup: filters on orders.reference, which has no index. */
  @Transactional(readOnly = true)
  public List<PurchaseOrder> ordersByReference(String reference) {
    return orders.findByReference(reference);
  }

  /** Fixed lookup: filters on the indexed customers.email column. */
  @Transactional(readOnly = true)
  public List<PurchaseOrder> ordersByCustomerEmail(String email) {
    return orders.findByCustomerEmail(email);
  }

  /** Two SELECTs: the order summary and the customer count. */
  @Transactional(readOnly = true)
  public OrderDashboard orderDashboard() {
    List<OrderSummary> summaries = recentOrderSummaries();
    return new OrderDashboard(summaries, customers.count(), summaries.size());
  }

  /** Regression: adds a redundant COUNT query, for three SELECTs in total. */
  @Transactional(readOnly = true)
  public OrderDashboard orderDashboardWithExtraCount() {
    List<OrderSummary> summaries = recentOrderSummaries();
    return new OrderDashboard(summaries, customers.count(), orders.count());
  }

  /** One SELECT on a read path. */
  @Transactional
  public String readOrderStatus(long orderId) {
    return orders.findById(orderId).map(PurchaseOrder::getStatus).orElseThrow();
  }

  /** Regression: the read path also updates the row it reads. */
  @Transactional
  public String readOrderStatusAndMarkViewed(long orderId) {
    PurchaseOrder order = orders.findById(orderId).orElseThrow();
    order.markViewed(LocalDateTime.now());
    return order.getStatus();
  }

  private OrderSummary toSummary(PurchaseOrder order) {
    return new OrderSummary(
        order.getId(),
        order.getCustomer().getName(),
        order.getStatus(),
        order.getTotal());
  }
}
