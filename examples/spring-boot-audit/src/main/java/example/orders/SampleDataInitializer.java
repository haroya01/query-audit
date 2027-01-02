package example.orders;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** Seeds four customers and six orders once, before the tests start auditing. */
@Component
public class SampleDataInitializer implements ApplicationRunner {

  private final CustomerRepository customers;
  private final PurchaseOrderRepository orders;

  public SampleDataInitializer(CustomerRepository customers, PurchaseOrderRepository orders) {
    this.customers = customers;
    this.orders = orders;
  }

  @Override
  @Transactional
  public void run(ApplicationArguments args) {
    if (customers.count() > 0) {
      return;
    }
    Customer alice = customers.save(new Customer("Alice", "alice@example.test"));
    Customer bob = customers.save(new Customer("Bob", "bob@example.test"));
    Customer carol = customers.save(new Customer("Carol", "carol@example.test"));
    Customer dave = customers.save(new Customer("Dave", "dave@example.test"));

    LocalDateTime start = LocalDateTime.of(2026, 1, 1, 9, 0);
    orders.save(
        new PurchaseOrder(alice, "ORD-2026-0001", "NEW", new BigDecimal("42.50"), start));
    orders.save(
        new PurchaseOrder(bob, "ORD-2026-0002", "PAID", new BigDecimal("18.00"), start.plusDays(1)));
    orders.save(
        new PurchaseOrder(
            carol, "ORD-2026-0003", "SHIPPED", new BigDecimal("75.00"), start.plusDays(2)));
    orders.save(
        new PurchaseOrder(alice, "ORD-2026-0004", "PAID", new BigDecimal("12.00"), start.plusDays(3)));
    orders.save(
        new PurchaseOrder(dave, "ORD-2026-0005", "NEW", new BigDecimal("120.00"), start.plusDays(4)));
    orders.save(
        new PurchaseOrder(
            bob, "ORD-2026-0006", "SHIPPED", new BigDecimal("9.99"), start.plusDays(5)));
  }
}
