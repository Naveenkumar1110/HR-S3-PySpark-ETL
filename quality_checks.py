
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum

spark = (
    SparkSession.builder
    .appName("HR_Data_Quality")
    .master("local[*]")
    .getOrCreate()
)

employees = spark.read.parquet(
    "output/gold/employee_metrics"
)

departments = spark.read.parquet(
    "output/gold/department_summary"
)

print("\n--- DATA QUALITY CHECKS ---")

# 1. Check duplicate employees
duplicates = (
    employees.groupBy("employee_id")
    .count()
    .filter(col("count") > 1)
    .count()
)
print("Duplicate employee IDs:", duplicates)

# 2. Check negative tenure
negative_tenure = employees.filter(
    col("tenure_days") < 0
).count()
print("Negative tenure records:", negative_tenure)

# 3. Check invalid absenteeism rates
invalid_rates = employees.filter(
    (col("absenteeism_rate") < 0) |
    (col("absenteeism_rate") > 1)
).count()
print("Invalid absenteeism rates:", invalid_rates)

# 4. Reconcile employee counts
department_employee_total = departments.agg(
    spark_sum("total_employees")
).first()[0]

gold_employee_count = employees.count()

print("Gold employees:", gold_employee_count)
print("Department employee total:", department_employee_total)
print(
    "Employee count reconciliation:",
    "PASS" if department_employee_total == gold_employee_count
    else "FAIL"
)

# 5. Check duplicate departments
duplicate_departments = (
    departments.groupBy("department_id")
    .count()
    .filter(col("count") > 1)
    .count()
)
print("Duplicate departments:", duplicate_departments)

spark.stop()
