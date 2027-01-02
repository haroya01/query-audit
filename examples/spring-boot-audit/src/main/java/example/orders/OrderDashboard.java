package example.orders;

import java.util.List;

public record OrderDashboard(List<OrderSummary> summaries, long customerCount, long orderCount) {}
