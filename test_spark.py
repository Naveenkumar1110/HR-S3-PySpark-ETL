
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("HR_ETL_Test")
    .master("local[*]")
    .getOrCreate()
)

print("PySpark Version:", spark.version)
print("Spark is working successfully!")

spark.stop()
