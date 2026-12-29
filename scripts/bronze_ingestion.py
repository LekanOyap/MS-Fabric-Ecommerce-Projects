BRONZE LAYER - 
# Load messy CSVs
path = "/lakehouse/default/Files/raw/customer360/"

customers_raw = spark.read.option("header", True).csv(path + "customers.csv")
orders_raw = spark.read.option("header", True).csv(path + "orders.csv")
payments_raw = spark.read.option("header", True).csv(path + "payments.csv")
support_raw = spark.read.option("header", True).csv(path + "support_tickets.csv")
web_raw = spark.read.option("header", True).csv(path + "web_activities.csv")

# Save as Bronze Delta Tables
customers_raw.write.format("delta").mode("overwrite").saveAsTable("bronze.customers")
orders_raw.write.format("delta").mode("overwrite").saveAsTable("bronze.orders")
payments_raw.write.format("delta").mode("overwrite").saveAsTable("bronze.payments")
support_raw.write.format("delta").mode("overwrite").saveAsTable("bronze.support")
web_raw.write.format("delta").mode("overwrite").saveAsTable("bronze.web")
