from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("ViewResults").getOrCreate()
df = spark.read.parquet("task_part_2/data/gold/avg_stats")
df.show(20, truncate=False)
