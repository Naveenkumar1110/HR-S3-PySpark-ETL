"""Final HR Silver/Gold PySpark transformation from validated quality_v2 Parquet.

Run from the HR_S3_PySpark_ETL project root:
    python hr_final_silver_gold.py

Input:  output/quality_v2/accepted/{employees,departments,attendance}
Output: output/final_v1/{silver,gold,audit} (does not change earlier outputs)
Business rules:
- One daily attendance row per employee/date, taking MAX logged hours.
- Zero hours means absent; the denominator is recorded valid employee-days.
- >20% absenteeism is high (strictly greater).
- Potential attrition risk is a rule-based flag (not a prediction):
  currently active, measured attendance, rate >20%, and tenure <12 calendar months.
- As-of date must agree with the validation script's REPORT_DATE.
"""
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

ROOT = Path("output")
SOURCE = ROOT / "quality_v2" / "accepted"
DEST = ROOT / "final_v1"
AS_OF = "2026-11-26"  # Must match REPORT_DATE in hr_quality_pipeline.py

spark = (SparkSession.builder
         .appName("HR_Final_Silver_Gold")
         .master("local[*]")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def assert_check(label, condition):
    if not condition:
        raise AssertionError(f"FAILED: {label}")
    print(f"PASS: {label}")


def parquet(path):
    if not path.exists():
        raise FileNotFoundError(f"Missing input: {path}; run hr_quality_pipeline.py first")
    return spark.read.parquet(str(path))


try:
    departments = parquet(SOURCE / "departments").select("department_id", "department_name")
    employees = parquet(SOURCE / "employees").select(
        "employee_id", "employee_name", "department_id", "hire_date", "termination_date", "gender"
    )
    attendance = parquet(SOURCE / "attendance").select(
        "attendance_id", "employee_id", "attendance_date", "hours_worked"
    )
    quality_audit = parquet(ROOT / "quality_v2" / "audit")
    as_of = F.to_date(F.lit(AS_OF))

    source_counts = {
        "departments": departments.count(),
        "employees": employees.count(),
        "attendance": attendance.count(),
    }
    print("Accepted source counts:", source_counts)

    # Fail early instead of silently losing records in an inner join.
    assert_check("Unique department IDs", departments.select("department_id").distinct().count() == source_counts["departments"])
    assert_check("Unique employee IDs", employees.select("employee_id").distinct().count() == source_counts["employees"])
    assert_check("Unique attendance IDs", attendance.select("attendance_id").distinct().count() == source_counts["attendance"])
    assert_check("Employees reference valid departments",
                 employees.join(departments, "department_id", "left_anti").count() == 0)
    assert_check("Attendance references valid employees",
                 attendance.join(employees, "employee_id", "left_anti").count() == 0)
    assert_check("Valid attendance hours",
                 attendance.filter(F.col("hours_worked").isNull() | F.isnan("hours_worked") |
                                   (F.col("hours_worked") < 0)).count() == 0)
    assert_check("Valid employment dates",
                 employees.filter(F.col("hire_date").isNull() | (F.col("hire_date") > as_of) |
                                  (F.col("termination_date") < F.col("hire_date")) |
                                  (F.col("termination_date") > as_of)).count() == 0)

    # SILVER: consolidate out-of-order/multiple logs to one employee-day.
    # This follows the capstone's MAX(hours_worked) rule rather than summing shifts.
    daily = (attendance.groupBy("employee_id", "attendance_date")
             .agg(F.max("hours_worked").alias("hours_worked"),
                  F.count("*").alias("source_log_count"))
             .withColumn("is_absent", F.col("hours_worked") == 0)
             .withColumn("is_eight_hour_compliant", F.col("hours_worked") >= 8))

    # Retain attendance primary-key grain: (employee_id, attendance_date).
    consolidated = daily.count()
    collapsed = source_counts["attendance"] - consolidated
    assert_check("Attendance daily records do not exceed accepted logs", collapsed >= 0)
    assert_check("Unique employee/day grain", daily.select("employee_id", "attendance_date").distinct().count() == consolidated)

    # Silver employee dimension with tenure as-of report date.
    # Terminated employees are evaluated at termination date.
    employee_dim = (employees
        .withColumn("end_for_tenure", F.coalesce("termination_date", as_of))
        .withColumn("tenure_days", F.datediff("end_for_tenure", "hire_date"))
        .withColumn("is_active", F.col("termination_date").isNull())
        .drop("end_for_tenure"))

    assert_check("Non-negative tenure", employee_dim.filter(F.col("tenure_days") < 0).count() == 0)

    # GOLD: aggregate per-employee observed attendance.
    attendance_metrics = (daily.groupBy("employee_id")
        .agg(F.count("*").alias("recorded_days"),
             F.sum(F.col("is_absent").cast("long")).alias("absent_days"),
             F.sum("hours_worked").alias("total_hours_worked"),
             F.sum(F.col("is_eight_hour_compliant").cast("long")).alias("eight_hour_compliant_days")))

    metrics = (employee_dim.join(attendance_metrics, "employee_id", "left")
        .fillna({"recorded_days": 0, "absent_days": 0, "total_hours_worked": 0.0,
                 "eight_hour_compliant_days": 0})
        .withColumn("absenteeism_rate", F.when(F.col("recorded_days") > 0,
                                                 F.col("absent_days") / F.col("recorded_days")))
        .withColumn("attendance_compliance_rate", F.when(F.col("recorded_days") > 0,
                                                            F.col("eight_hour_compliant_days") / F.col("recorded_days")))
        .withColumn("high_absenteeism", F.when(F.col("recorded_days") > 0,
                                                 F.col("absenteeism_rate") > F.lit(0.20)))
        .withColumn("potential_attrition_risk", F.when(
            (F.col("is_active")) & (F.col("recorded_days") > 0),
            (F.col("absenteeism_rate") > F.lit(0.20)) &
            (as_of < F.add_months(F.col("hire_date"), 12))
        )))

    # Attach current department to each consolidated attendance date for reporting.
    fact_with_department = (daily.join(employee_dim.select("employee_id", "department_id"),
                                       "employee_id", "inner"))
    department_summary = (metrics.join(departments, "department_id", "inner")
        .groupBy("department_id", "department_name")
        .agg(F.count("*").alias("total_employees"),
             F.sum("recorded_days").alias("recorded_days"),
             F.sum("absent_days").alias("absent_days"),
             F.sum("total_hours_worked").alias("total_hours_worked"))
        .withColumn("absenteeism_rate", F.when(F.col("recorded_days") > 0,
                                                 F.col("absent_days") / F.col("recorded_days"))))

    month_bucket = F.date_trunc("month", F.col("attendance_date")).cast("date")
    monthly = (fact_with_department.withColumn("month", month_bucket)
        .groupBy("department_id", "month")
        .agg(F.count("*").alias("recorded_days"),
             F.sum(F.col("is_absent").cast("long")).alias("absent_days"),
             F.sum("hours_worked").alias("total_hours_worked"))
        .withColumn("absenteeism_rate", F.col("absent_days") / F.col("recorded_days")))

    quarterly = (fact_with_department
        .withColumn("year", F.year("attendance_date"))
        .withColumn("quarter", F.quarter("attendance_date"))
        .groupBy("department_id", "year", "quarter")
        .agg(F.count("*").alias("recorded_days"),
             F.sum(F.col("is_absent").cast("long")).alias("absent_days"),
             F.sum("hours_worked").alias("total_hours_worked"))
        .withColumn("absenteeism_rate", F.col("absent_days") / F.col("recorded_days")))

    # Reconciliation: quality accepted counts and downstream transformation grains.
    audit_accepted = {r["dataset"]: r["accepted"] for r in quality_audit.collect()}
    for name, count in source_counts.items():
        assert_check(f"Quality audit agrees with accepted {name}", audit_accepted[name] == count)
    assert_check("Employee count carried to Gold", metrics.count() == source_counts["employees"])
    assert_check("Department counts reconcile", department_summary.agg(F.sum("total_employees")).first()[0] == source_counts["employees"])
    assert_check("Daily counts reconcile with department summaries",
                 department_summary.agg(F.sum("recorded_days")).first()[0] == consolidated)
    assert_check("Monthly recorded days reconcile", monthly.agg(F.sum("recorded_days")).first()[0] == consolidated)
    assert_check("Quarterly recorded days reconcile", quarterly.agg(F.sum("recorded_days")).first()[0] == consolidated)
    assert_check("Absenteeism in [0,1]", metrics.filter((F.col("absenteeism_rate") < 0) |
                                                       (F.col("absenteeism_rate") > 1)).count() == 0)

    # Write only to new directories: existing output/silver, output/gold stay intact.
    output_frames = {
        "silver/dim_department": departments,
        "silver/dim_employee": employee_dim,
        "silver/fact_attendance": daily,
        "gold/employee_metrics": metrics,
        "gold/department_summary": department_summary,
        "gold/monthly_department_attendance": monthly,
        "gold/quarterly_department_attendance": quarterly,
    }
    for name, df in output_frames.items():
        df.coalesce(1).write.mode("overwrite").parquet(str(DEST / name))
        print("Saved:", DEST / name)

    audit_data = [
        ("departments", source_counts["departments"], source_counts["departments"], 0),
        ("employees", source_counts["employees"], source_counts["employees"], 0),
        ("attendance_logs", source_counts["attendance"], consolidated, collapsed),
    ]
    output_audit = spark.createDataFrame(
        audit_data, ["dataset", "accepted_input", "output_rows", "consolidated_log_rows"]
    )
    output_audit.coalesce(1).write.mode("overwrite").parquet(str(DEST / "audit" / "transformation_audit"))

    print("\nFINAL COUNTS")
    print("Accepted employees:", source_counts["employees"])
    print("Accepted departments:", source_counts["departments"])
    print("Accepted attendance logs:", source_counts["attendance"])
    print("Daily consolidated attendance:", consolidated)
    print("Attendance logs consolidated:", collapsed)
    print("Gold department summary rows:", department_summary.count())
    print("Gold monthly summary rows:", monthly.count())
    print("Gold quarterly summary rows:", quarterly.count())
    print(f"\nFinal Silver/Gold saved to {DEST}/; earlier output/silver and output/gold unchanged.")
finally:
    spark.stop()
