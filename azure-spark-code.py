from pyspark.sql import functions as F
from pyspark.sql.window import Window

storage = "sbgdatalake2"  # <--- change if needed
raw_orders = f"abfss://raw@{storage}.dfs.core.windows.net/order.json"
raw_users  = f"abfss://raw@{storage}.dfs.core.windows.net/user.json"
silver_path = f"abfss://silver@{storage}.dfs.core.windows.net/orders_delta/"
gold_path   = f"abfss://gold@{storage}.dfs.core.windows.net/"

# Read raw
df_orders_raw = spark.read.option("multiLine","true").json(raw_orders)
df_users_raw  = spark.read.option("multiLine","true").json(raw_users)
display(df_orders_raw)
display(df_orders_raw)

# Clean + enrich
df_clean = (
    df_orders_raw
    .withColumn("ingested_at", F.current_timestamp())
    .withColumn("order_ts", F.to_timestamp("order_date","yyyy-MM-dd'T'HH:mm:ss'Z'"))
    .withColumn("dt", F.to_date("order_ts"))
    .withColumn("total_value", (F.col("price")*F.col("quantity")).cast("bigint"))
    .filter(F.col("user_id").isNotNull() & F.col("order_ts").isNotNull())
)

print("👉 CLEAN Data (nulls removed, extra columns added)")
display(df_clean)

# Dedup by order_id (keep latest by time)
w = Window.partitionBy("order_id").orderBy(F.col("order_ts").desc())
df_silver = df_clean.withColumn("rn", F.row_number().over(w)).filter("rn=1").drop("rn")

print("👉 DEDUP Data")
display(df_silver)

# Write SILVER (Delta, partition=dt)
(df_silver.write.format("delta").mode("overwrite").partitionBy("dt").save(silver_path))
print("✅ Silver written:", silver_path)

# GOLD A) Daily Net Revenue
daily_net = (df_silver.filter(F.col("status")=="Delivered")
             .groupBy("dt").agg(F.sum("total_value").alias("net_revenue")))
(daily_net.write.format("delta").mode("overwrite").save(gold_path+"daily_net_delta/"))

display(daily_net)

# GOLD B) Category Revenue
cat_rev = (df_silver.filter(F.col("status")=="Delivered")
           .groupBy("category").agg(F.sum("total_value").alias("revenue")))
(cat_rev.write.format("delta").mode("overwrite").save(gold_path+"category_rev_delta/"))
display(cat_rev)


# GOLD C) Enriched Orders (JOIN with users)
orders_enriched = (df_silver.join(df_users_raw, on="user_id", how="left")
                   .select("order_id","user_id","name","region","product","category","total_value","status","dt"))
(orders_enriched.write.format("delta").mode("overwrite").save(gold_path+"orders_enriched_delta/"))
display(orders_enriched)

print("✅ Silver & Gold written.")
