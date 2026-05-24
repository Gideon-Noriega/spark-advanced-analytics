# %% [markdown]
# # Data Exploration
# Explore e-commerce clickstream and order data.

# %%
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[*]").appName("exploration").getOrCreate()

# %%
clicks = spark.read.json("./data/clickstream.json")
orders = spark.read.json("./data/orders.json")
print(f"Clicks: {clicks.count():,}")
print(f"Orders: {orders.count():,}")

# %%
clicks.printSchema()
clicks.groupBy("event_type").count().orderBy(F.desc("count")).show()

# %%
clicks.withColumn("hour", F.hour(F.to_timestamp("event_timestamp"))).groupBy("hour").count().orderBy("hour").show(24)

# %%
orders.describe("total_amount").show()
orders.groupBy("status").count().show()

# %%
spark.stop()
