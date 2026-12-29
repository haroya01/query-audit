package example.orders;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import java.math.BigDecimal;
import java.time.LocalDateTime;

@Entity
@Table(name = "orders", indexes = @Index(name = "idx_orders_customer_id", columnList = "customer_id"))
public class PurchaseOrder {

  @Id
  @GeneratedValue(strategy = GenerationType.IDENTITY)
  private Long id;

  @ManyToOne(fetch = FetchType.LAZY, optional = false)
  @JoinColumn(name = "customer_id", nullable = false)
  private Customer customer;

  // Deliberately not indexed: the missing-index example filters on this column.
  @Column(nullable = false)
  private String reference;

  @Column(nullable = false)
  private String status;

  @Column(nullable = false, precision = 12, scale = 2)
  private BigDecimal total;

  @Column(name = "created_at", nullable = false)
  private LocalDateTime createdAt;

  @Column(name = "last_viewed_at")
  private LocalDateTime lastViewedAt;

  protected PurchaseOrder() {}

  public PurchaseOrder(
      Customer customer,
      String reference,
      String status,
      BigDecimal total,
      LocalDateTime createdAt) {
    this.customer = customer;
    this.reference = reference;
    this.status = status;
    this.total = total;
    this.createdAt = createdAt;
  }

  public void markViewed(LocalDateTime viewedAt) {
    this.lastViewedAt = viewedAt;
  }

  public Long getId() {
    return id;
  }

  public Customer getCustomer() {
    return customer;
  }

  public String getReference() {
    return reference;
  }

  public String getStatus() {
    return status;
  }

  public BigDecimal getTotal() {
    return total;
  }

  public LocalDateTime getCreatedAt() {
    return createdAt;
  }

  public LocalDateTime getLastViewedAt() {
    return lastViewedAt;
  }
}
