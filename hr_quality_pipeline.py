"""HR S3/PySpark capstone: validation, rejected records and ETL audit.

Reads previously downloaded raw CSVs in data/raw/. Does NOT overwrite existing
output/silver or output/gold. Run with: python hr_quality_pipeline.py
"""
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

REPORT_DATE = date(2026, 11, 26).isoformat()
RAW = Path("data/raw")
OUT = "output/quality_v2"

spark = (SparkSession.builder.appName("HR_Quality_Audit")
         .master("local[*]").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

rejected_parts = []
audit_rows = []


def read_raw(dataset):
    df = spark.read.option("header", True).csv(str(RAW / f"{dataset}.csv"))
    df = df.withColumn("_raw_json", F.to_json(F.struct(*df.columns)))
    return df


def reject_if(df, condition, reason, dataset):
    """Reject rows matching a rule, keeping an auditable copy of source fields."""
    bad = df.filter(condition)
    rejected_parts.append(bad.select(
        F.lit(dataset).alias("dataset"),
        F.lit(reason).alias("rejection_reason"),
        F.col("_raw_json").alias("raw_record")))
    return df.filter(~F.coalesce(condition, F.lit(False)))


def reject_duplicates(df, key, dataset):
    # Sort all original source fields for a reproducible tie-breaker.
    order = F.col("_raw_json").asc()
    w = Window.partitionBy(key).orderBy(order)
    staged = df.withColumn("_row_number", F.row_number().over(w))
    accepted = reject_if(staged, F.col("_row_number") > 1,
                         f"Duplicate {key}", dataset)
    return accepted.drop("_row_number")


def audit(dataset, extracted, accepted):
    accepted_count = accepted.count()
    rejected_count = sum(p.filter(F.col("dataset") == dataset).count()
                         for p in rejected_parts)
    if extracted != accepted_count + rejected_count:
        raise AssertionError(f"Count mismatch in {dataset}")
    audit_rows.append((dataset, extracted, accepted_count, rejected_count))


# 1. Departments
raw_dept = read_raw("departments")
d = (raw_dept
     .withColumn("department_id", F.expr("try_cast(trim(department_id) as bigint)"))
     .withColumn("department_name", F.trim("department_name")))
d = reject_if(d, F.col("department_id").isNull() | (F.col("department_id") <= 0),
              "Missing or invalid department ID", "departments")
d = reject_if(d, F.col("department_name").isNull() | (F.col("department_name") == ""),
              "Missing department name", "departments")
d = reject_duplicates(d, "department_id", "departments")
audit("departments", raw_dept.count(), d)

# 2. Employees
raw_emp = read_raw("employees")
e = (raw_emp
     .withColumn("employee_id", F.expr("try_cast(trim(employee_id) as bigint)"))
     .withColumn("department_id", F.expr("try_cast(trim(department_id) as bigint)"))
     .withColumn("employee_name", F.trim("employee_name"))
     .withColumn("hire_date", F.expr("try_cast(substring(trim(hire_date), 1, 10) as date)"))
     .withColumn("termination_date", F.expr(
         "try_cast(substring(trim(termination_date), 1, 10) as date)")))
e = reject_if(e, F.col("employee_id").isNull() | (F.col("employee_id") <= 0) |
              F.col("employee_name").isNull() | (F.col("employee_name") == ""),
              "Missing/invalid employee ID or name", "employees")
e = reject_if(e, F.col("hire_date").isNull() |
              (F.col("hire_date") > F.lit(REPORT_DATE).cast("date")),
              "Missing/invalid/future hire date", "employees")
# Detect bad non-empty termination source values separately using the raw JSON.
# (Avoid relying on parsed null to distinguish blank from malformed.)
e = e.withColumn("_original_termination", F.get_json_object("_raw_json", "$.termination_date"))
e = reject_if(e,
              ((F.length(F.trim(F.coalesce(F.col("_original_termination"), F.lit("")))) > 0)
               & F.col("termination_date").isNull()) |
              (F.col("termination_date") < F.col("hire_date")) |
              (F.col("termination_date") > F.lit(REPORT_DATE).cast("date")),
              "Invalid termination date", "employees")
e = reject_if(e, F.col("department_id").isNull() | (F.col("department_id") <= 0),
              "Missing/invalid department ID", "employees")
e = reject_if(e,
              ~F.col("department_id").isin([r.department_id for r in d.select("department_id").collect()]),
              "Unknown department", "employees")
e = reject_duplicates(e, "employee_id", "employees")
audit("employees", raw_emp.count(), e)

# 3. Attendance
raw_att = read_raw("attendance")
a = (raw_att
     .withColumn("attendance_id", F.expr("try_cast(trim(attendance_id) as bigint)"))
     .withColumn("employee_id", F.expr("try_cast(trim(employee_id) as bigint)"))
     .withColumn("attendance_date", F.expr("try_cast(substring(trim(attendance_date), 1, 10) as date)"))
     .withColumn("hours_worked", F.expr("try_cast(trim(hours_worked) as double)")))
a = reject_if(a, F.col("attendance_id").isNull() | (F.col("attendance_id") <= 0) |
              F.col("employee_id").isNull() | (F.col("employee_id") <= 0),
              "Missing/invalid attendance or employee ID", "attendance")
a = reject_if(a, F.col("attendance_date").isNull() |
              (F.col("attendance_date") > F.lit(REPORT_DATE).cast("date")),
              "Missing/invalid/future attendance date", "attendance")
a = reject_if(a, F.col("hours_worked").isNull() | F.isnan("hours_worked") |
              (F.col("hours_worked") < 0),
              "Missing/invalid/negative hours", "attendance")
a = reject_duplicates(a, "attendance_id", "attendance")
lookup = e.select("employee_id", "hire_date", "termination_date").withColumn(
    "_found_employee", F.lit(True))
a = a.join(lookup, on="employee_id", how="left")
a = reject_if(a, F.col("_found_employee").isNull(),
              "Unknown/invalid employee", "attendance")
a = reject_if(a,
              (F.col("attendance_date") < F.col("hire_date")) |
              (F.col("attendance_date") > F.coalesce(F.col("termination_date"),
                                                     F.lit(REPORT_DATE).cast("date"))),
              "Attendance outside employment period", "attendance")
audit("attendance", raw_att.count(), a)

# 4. Persist accepted/rejected/audit without touching current Silver/Gold
for name, data, cols in [
    ("departments", d, ["department_id", "department_name"]),
    ("employees", e, ["employee_id", "employee_name", "department_id",
                       "hire_date", "termination_date", "gender"]),
    ("attendance", a, ["attendance_id", "employee_id", "attendance_date", "hours_worked"]),
]:
    data.select(*cols).write.mode("overwrite").parquet(f"{OUT}/accepted/{name}")

rejected = rejected_parts[0]
for p in rejected_parts[1:]:
    rejected = rejected.unionByName(p)
rejected.write.mode("overwrite").parquet(f"{OUT}/rejected")

summary = spark.createDataFrame(audit_rows, ["dataset", "extracted", "accepted", "rejected"])
summary.write.mode("overwrite").parquet(f"{OUT}/audit")
summary.orderBy("dataset").show(truncate=False)
rejected.groupBy("dataset", "rejection_reason").count().orderBy("dataset", "rejection_reason").show(100, truncate=False)
print(f"Outputs saved to {OUT}/ (existing Silver/Gold unchanged)")
spark.stop()
