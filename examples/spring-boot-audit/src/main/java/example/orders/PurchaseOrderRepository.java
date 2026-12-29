package example.orders;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface PurchaseOrderRepository extends JpaRepository<PurchaseOrder, Long> {

  /** Naive read: leaves the lazy customer association to be fetched for every order. */
  List<PurchaseOrder> findAllByOrderByCreatedAtDesc();

  /** Fixed read: one query that also loads each customer. */
  @Query("select o from PurchaseOrder o join fetch o.customer order by o.createdAt desc")
  List<PurchaseOrder> findAllWithCustomer();

  /** Filters on the unindexed, high-selectivity reference column. */
  List<PurchaseOrder> findByReference(String reference);

  /** Filters on the unique customers.email index. */
  @Query(
      "select o from PurchaseOrder o where o.customer.email = :email"
          + " order by o.createdAt desc")
  List<PurchaseOrder> findByCustomerEmail(@Param("email") String email);
}
