from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Verify_HR_Gold")
    .master("local[*]")
    .getOrCreate()
)

employees = spark.read.parquet(
    "output/gold/employee_metrics"
)

departments = spark.read.parquet(
    "output/gold/department_summary"
)

print("Gold Employee Metrics:", employees.count())
print("Gold Department Summaries:", departments.count())

employees.select(
    "employee_id",
    "absenteeism_rate",
    "tenure_days"
).show(10)

departments.show(10, truncate=False)

spark.stop()