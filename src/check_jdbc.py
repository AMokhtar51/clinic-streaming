import os
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("PostgresConnectionTest")
    .getOrCreate()
)

try:
    test_df = (
        spark.read
        .format("jdbc")
        .option("url", os.getenv("POSTGRES_JDBC_URL"))
        .option("dbtable", "(SELECT 1 AS connection_test) AS test")
        .option("user", os.getenv("POSTGRES_USER"))
        .option("password", os.getenv("POSTGRES_PASSWORD"))
        .option("driver", "org.postgresql.Driver")
        .load()
    )

    test_df.show()
    print("SUCCESS: Spark connected to PostgreSQL!")

finally:
    spark.stop()
