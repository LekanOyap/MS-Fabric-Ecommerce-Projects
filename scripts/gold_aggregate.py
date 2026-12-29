-----GOLD 

cust = spark.table("silver.customers").alias("c")
orders = spark.table("silver.orders").alias("o")
payments = spark.table("silver.payments").alias("p")
support = spark.table("silver.support").alias("s")
web = spark.table("silver.web").alias("w")

customer360 = (
    cust
    .join(orders, "customer_id", "left")
    .join(payments, "customer_id", "left")
    .join(support, "customer_id", "left")
    .join(web, "customer_id", "left")
    .select(
        "c.customer_id", "c.name", "c.email", "c.gender", "c.dob", "c.location",
        "o.order_id", "o.order_date", "o.amount", "o.status",
        "p.payment_method", "p.payment_status", "p.amount",
        "s.ticket_id", "s.issue_type", "s.ticket_date", "s.resolution_status",
        "w.page_viewed", "w.device_type", "w.session_time"
    )
)

customer360.write.format("delta").mode("overwrite").saveAsTable("gold.customer360")
