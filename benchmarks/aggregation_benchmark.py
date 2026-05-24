"""Aggregation benchmarks."""
import time, click
from pyspark.sql import functions as F
from src.utils.spark_session import create_spark_session
from src.optimizations.skew_handling import two_phase_aggregation

@click.command()
@click.option("--master", default="local[*]")
@click.option("--num-rows", default=5000000)
def main(master, num_rows):
    spark = create_spark_session(app_name="agg-bench", master=master, enable_aqe=False)
    df = (spark.range(num_rows)
        .withColumn("key", F.when(F.rand()<0.4, F.lit("hot")).otherwise((F.rand()*10000).cast("int").cast("string")))
        .withColumn("value", F.rand()*1000))
    df.cache(); df.count()
    s=time.time(); df.groupBy("key").agg(F.sum("value"),F.count("*")).count()
    print(f"  standard: {time.time()-s:.2f}s")
    s=time.time(); two_phase_aggregation(df,"key","value").count()
    print(f"  two_phase: {time.time()-s:.2f}s")
    spark.conf.set("spark.sql.adaptive.enabled","true")
    s=time.time(); df.groupBy("key").agg(F.sum("value"),F.count("*")).count()
    print(f"  aqe: {time.time()-s:.2f}s")
    spark.stop()

if __name__ == "__main__":
    main()
