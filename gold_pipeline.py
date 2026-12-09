
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum, max as spark_max,
    when, lit, datediff, round as spark_round,
    coalesce
)

spark = (
    SparkSession.builder
    .appName("HR_Gold_Analytics")
    .master("local[*]")
    .getOrCreate()
)

# STEP 1: READ SILVER PARQUET FILES
employees = spark.read.parquet("output/silver/employees")
departments = spark.read.parquet("output/silver/departments")
attendance = spark.read.parquet("output/silver/attendance")

print("Silver files loaded successfully")

# Reporting date for this run
report_date = lit("2026-11-26").cast("date")

# STEP 2: KEEP EMPLOYEES WITH VALID DEPARTMENTS
valid_employees = employees.join(
    departments.select("department_id"),
    on="department_id",
    how="inner"
)

# STEP 3: VALIDATE ATTENDANCE AGAINST EMPLOYMENT DATES
valid_attendance = (
    attendance.join(
        valid_employees.select(
            "employee_id", "hire_date", "termination_date"
        ),
        on="employee_id",
        how="inner"
    )
    .filter(
        (col("attendance_date") >= col("hire_date"))
        & (col("attendance_date") <= report_date)
        & (
            col("termination_date").isNull()
            | (col("attendance_date") <= col("termination_date"))
        )
    )
)

# STEP 4: CONSOLIDATE MULTIPLE LOGS PER EMPLOYEE/DAY
daily_attendance = valid_attendance.groupBy(
    "employee_id", "attendance_date"
).agg(
    spark_max("hours_worked").alias("hours_worked")
)

daily_attendance = daily_attendance.withColumn(
    "is_absent",
    when(col("hours_worked") == 0, 1).otherwise(0)
)

# STEP 5: CALCULATE EMPLOYEE ATTENDANCE METRICS
attendance_metrics = daily_attendance.groupBy(
    "employee_id"
).agg(
    count("*").alias("recorded_days"),
    spark_sum("is_absent").alias("absent_days"),
    spark_sum("hours_worked").alias("total_hours_worked")
)

# STEP 6: COMBINE WITH EMPLOYEE INFORMATION
employee_metrics = valid_employees.join(
    attendance_metrics,
    on="employee_id",
    how="left"
)

employee_metrics = (
    employee_metrics
    .withColumn(
        "recorded_days",
        coalesce(col("recorded_days"), lit(0))
    )
    .withColumn(
        "absent_days",
        coalesce(col("absent_days"), lit(0))
    )
    .withColumn(
        "total_hours_worked",
        coalesce(col("total_hours_worked"), lit(0.0))
    )
    .withColumn(
        "absenteeism_rate",
        when(
            col("recorded_days") > 0,
            spark_round(
                col("absent_days") / col("recorded_days"),
                4
            )
        )
    )
    .withColumn(
        "tenure_days",
        datediff(
            coalesce(col("termination_date"), report_date),
            col("hire_date")
        )
    )
    .withColumn(
        "high_absenteeism",
        when(
            col("absenteeism_rate").isNotNull(),
            col("absenteeism_rate") > 0.20
        )
    )
)

# STEP 7: SAVE GOLD EMPLOYEE METRICS
employee_metrics.write.mode("overwrite").parquet(
    "output/gold/employee_metrics"
)

# STEP 8: CREATE DEPARTMENT-LEVEL SUMMARY
department_summary = (
    employee_metrics
    .join(departments, on="department_id")
    .groupBy("department_id", "department_name")
    .agg(
        count("*").alias("total_employees"),
        spark_sum("recorded_days").alias("recorded_days"),
        spark_sum("absent_days").alias("absent_days"),
        spark_sum("total_hours_worked").alias("total_hours")
    )
    .withColumn(
        "absenteeism_rate",
        when(
            col("recorded_days") > 0,
            spark_round(
                col("absent_days") / col("recorded_days"),
                4
            )
        )
    )
)

department_summary.write.mode("overwrite").parquet(
    "output/gold/department_summary"
)

# STEP 9: VERIFY OUTPUT
print("Gold employee metrics:", employee_metrics.count())
print("Gold department summaries:", department_summary.count())

employee_metrics.select(
    "employee_id", "recorded_days",
    "absent_days", "absenteeism_rate", "tenure_days"
).show(5)

print("Gold pipeline completed successfully!")

spark.stop()
