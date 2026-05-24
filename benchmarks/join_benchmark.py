"""Join strategy benchmarks."""
import time, json, os, click
from pyspark.sql import functions as F
from src.utils.spark_session import create_spark_session
from src.optimizations.skew_handling import create_skewed_data, salted_join

@click.command()
@click.option("--master", default="local[*]")
@click.option("--scale", default="small")
def main(master, scale):
    sizes = {"small": 1000000, "medium": 10000000, "large": 100000000}
    spark = create_spark_session(app_name="join-bench", master=master, enable_aqe=False)
    n = sizes.get(scale, 1000000)
    fact, dim = create_skewed_data(spark, n)
    fact.cache(); dim.cache(); fact.count()
    s = time.time(); fact.join(dim, "join_key").count()
    print(f"  sort_merge: {time.time()-s:.2f}s")
    s = time.time(); fact.join(F.broadcast(dim), "join_key").count()
    print(f"  broadcast: {time.time()-s:.2f}s")
    _, t = salted_join(fact, dim, 10)
    print(f"  salted: {t:.2f}s")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    s = time.time(); fact.join(dim, "join_key").count()
    print(f"  aqe: {time.time()-s:.2f}s")
    spark.stop()

if __name__ == "__main__":
    main()
