# SQL practice bank

20 questions, 60 minutes: 6 easy, 8 medium, 6 hard. This is practice material; no attempt, score, or mentor use is recorded. Use the deduplicated v2 `raw` schema described in [Generator v2](../generator_v2.md).

Money: net ordered value includes all statuses; successful collections include only `payments.status = success`. Neither is accounting revenue.

1. **easy, 2 min:** List orders with their customer segment.

2. **easy, 2 min:** Count orders by status.

3. **easy, 2 min:** Find customers with no orders. Return a count.

4. **easy, 2 min:** Find the first and last order dates.

5. **easy, 2 min:** Count shipments and known delivery dates by carrier.

6. **easy, 2 min:** Count distinct products ordered.

7. **medium, 3 min:** Rank provinces by order count, preserving ties.

8. **medium, 3 min:** Compute daily order counts and a running total.

9. **medium, 3 min:** Compute day-to-day changes in daily orders.

10. **medium, 3 min:** Count latest journal states after deduplication by order.

11. **medium, 3 min:** Calculate successful collected payments without failed retries.

12. **medium, 3 min:** Sum net ordered value by product category.

13. **medium, 3 min:** Count promoted orders by status without M:M multiplication.

14. **medium, 3 min:** Compare ordered and shipped line counts per order.

15. **hard, 4 min:** Assign customer segment as of each order using half-open change intervals.

16. **hard, 4 min:** Find islands of consecutive active order dates.

17. **hard, 4 min:** Compute monthly order-activity cohort retention by first order month (all order statuses, including cancelled and processing).

18. **hard, 4 min:** Return median and 95th percentile order line counts.

19. **hard, 4 min:** Reconcile order value and collected payments without fanout.

20. **hard, 4 min:** Read this EXPLAIN plan: identify root type, estimates, and the status filter; explain why an index is not guaranteed to help.
