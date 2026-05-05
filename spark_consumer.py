from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, avg
from pyspark.sql.types import StructType, IntegerType, StringType

spark = SparkSession.builder \
    .appName("KafkaSparkStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType() \
    .add("user_id", IntegerType()) \
    .add("amount", IntegerType()) \
    .add("category", StringType()) \
    .add("timestamp", IntegerType())

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .load()

value_df = df.selectExpr("CAST(value AS STRING)")

json_df = value_df.select(
    from_json(col("value"), schema).alias("data")
).select("data.*")

result = json_df.groupBy("category") \
    .agg(avg("amount").alias("avg_amount"))

def write_to_csv(batch_df, batch_id):
    batch_df.toPandas().to_csv("data.csv", index=False)

query = result.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_to_csv) \
    .start()

query.awaitTermination()