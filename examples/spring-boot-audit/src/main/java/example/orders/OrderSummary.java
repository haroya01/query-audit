package example.orders;

import java.math.BigDecimal;

public record OrderSummary(long orderId, String customerName, String status, BigDecimal total) {}
