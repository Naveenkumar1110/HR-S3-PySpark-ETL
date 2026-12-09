
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, to_date

spark = (
    SparkSession.builder
    .appName("HR_S3_PySpark_ETL")
    .master("local[*]")
    .getOrCreate()
)

# EXTRACT: Read raw CSV files downloaded from S3
employees = spark.read.option("header", True).csv("data/raw/employees.csv")
departments = spark.read.option("header", True).csv("data/raw/departments.csv")
attendance = spark.read.option("header", True).csv("data/raw/attendance.csv")

print("Raw employee count:", employees.count())
print("Raw department count:", departments.count())
print("Raw attendance count:", attendance.count())

# TRANSFORM: Basic cleaning
clean_employees = (
    employees
    .withColumn("employee_name", trim(col("employee_name")))
    .withColumn("hire_date", to_date(col("hire_date")))
    .withColumn("termination_date", to_date(col("termination_date")))
    .withColumn("employee_id", col("employee_id").cast("long"))
    .withColumn("department_id", col("department_id").cast("long"))
    .filter(col("employee_id").isNotNull())
    .dropDuplicates(["employee_id"])
)

clean_departments = (
    departments
    .withColumn("department_id", col("department_id").cast("long"))
    .withColumn("department_name", trim(col("department_name")))
    .filter(col("department_id").isNotNull())
    .dropDuplicates(["department_id"])
)

clean_attendance = (
    attendance
    .withColumn("attendance_id", col("attendance_id").cast("long"))
    .withColumn("employee_id", col("employee_id").cast("long"))
    .withColumn("attendance_date", to_date(col("attendance_date")))
    .withColumn("hours_worked", col("hours_worked").cast("double"))
    .filter(
        col("employee_id").isNotNull()
        & col("attendance_date").isNotNull()
        & col("hours_worked").isNotNull()
        & (col("hours_worked") >= 0)
    )
    .dropDuplicates(["attendance_id"])
)

# LOAD: Write Parquet locally
clean_employees.write.mode("overwrite").parquet("output/silver/employees")
clean_departments.write.mode("overwrite").parquet("output/silver/departments")
clean_attendance.write.mode("overwrite").parquet("output/silver/attendance")

print("Initial CSV to Parquet processing completed!")

spark.stop()
