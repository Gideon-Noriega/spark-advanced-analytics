# %% [markdown]
# # Performance Tuning
# Compare query execution with different optimization settings.

# %%
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

spark = SparkSession.builder.master("local[*]").appName("perf-tuning").config("spark.sql.adaptive.enabled", "true").config("spark.sql.shuffle.partitions", "200").getOrCreate()

# %%
df = spark.range(5000000).withColumn("key", (F.rand()*1000).cast("int").cast("string")).withColumn("value", F.rand()*1000).withColumn("cat", F.concat(F.lit("c_"), (F.rand()*50).cast("int").cast("string")))
df.cache(); df.count()

# %% [markdown]
# ## AQE Partition Coalescing

# %%
spark.conf.set("spark.sql.adaptive.enabled", "true")
result = df.groupBy("cat").agg(F.sum("value"))
print(f"With AQE: {result.rdd.getNumPartitions()} partitions")

spark.conf.set("spark.sql.adaptive.enabled", "false")
result2 = df.groupBy("cat").agg(F.sum("value"))
print(f"Without AQE: {result2.rdd.getNumPartitions()} partitions")

# %% [markdown]
# ## Explain Plans

# %%
spark.conf.set("spark.sql.adaptive.enabled", "true")
dim = spark.range(100).select(F.col("id").cast("string").alias("key"), F.lit("val").alias("dim_val"))
df.join(dim, "key").explain(mode="formatted")

# %%
spark.stop()
