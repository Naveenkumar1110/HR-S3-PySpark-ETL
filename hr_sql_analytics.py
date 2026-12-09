"""Run 10 HR analytics questions with local Spark SQL over final_v1 Parquet.

Run from your HR_S3_PySpark_ETL project root:
    python hr_sql_analytics.py
No additional AWS services are required.
"""
from pathlib import Path
from pyspark.sql import SparkSession

BASE = Path('output/final_v1')
VIEWS = {
    'dim_department': 'silver/dim_department',
    'dim_employee': 'silver/dim_employee',
    'fact_attendance': 'silver/fact_attendance',
    'employee_metrics': 'gold/employee_metrics',
    'department_summary': 'gold/department_summary',
    'monthly_attendance': 'gold/monthly_department_attendance',
    'quarterly_attendance': 'gold/quarterly_department_attendance',
}

QUERIES = [
    ('01. Workforce distribution by department', '''
        SELECT department_name, total_employees
        FROM department_summary
        ORDER BY total_employees DESC, department_name
    '''),
    ('02. Department absenteeism (weighted by recorded days)', '''
        SELECT department_name, recorded_days, absent_days,
               ROUND(100.0 * absenteeism_rate, 2) AS absenteeism_pct
        FROM department_summary
        ORDER BY absenteeism_pct DESC NULLS LAST, department_name
    '''),
    ('03. Employees with high absenteeism (>20%)', '''
        SELECT employee_id, employee_name, department_id,
               recorded_days, absent_days,
               ROUND(100.0 * absenteeism_rate, 2) AS absenteeism_pct
        FROM employee_metrics
        WHERE high_absenteeism = true
        ORDER BY absenteeism_pct DESC, employee_id
        LIMIT 20
    '''),
    ('04. Potential attrition risk (rule-based)', '''
        SELECT employee_id, employee_name, tenure_days,
               recorded_days, ROUND(100.0 * absenteeism_rate, 2) AS absenteeism_pct
        FROM employee_metrics
        WHERE potential_attrition_risk = true
        ORDER BY absenteeism_pct DESC, employee_id
        LIMIT 20
    '''),
    ('05. Monthly absenteeism trends by department', '''
        SELECT d.department_name, m.month, m.recorded_days, m.absent_days,
               ROUND(100.0 * m.absenteeism_rate, 2) AS absenteeism_pct
        FROM monthly_attendance m
        INNER JOIN dim_department d ON m.department_id = d.department_id
        ORDER BY m.month DESC, d.department_name
        LIMIT 30
    '''),
    ('06. Quarterly attendance trends (all departments)', '''
        SELECT year, quarter, SUM(recorded_days) AS recorded_days,
               SUM(absent_days) AS absent_days,
               ROUND(100.0 * SUM(absent_days) / NULLIF(SUM(recorded_days), 0), 2)
                   AS absenteeism_pct
        FROM quarterly_attendance
        GROUP BY year, quarter
        ORDER BY year, quarter
    '''),
    ('07. Average employee tenure by department', '''
        SELECT d.department_name, COUNT(*) AS employees,
               ROUND(AVG(e.tenure_days) / 365.25, 2) AS avg_tenure_years
        FROM dim_employee e
        INNER JOIN dim_department d ON e.department_id = d.department_id
        GROUP BY d.department_name
        ORDER BY avg_tenure_years DESC, d.department_name
    '''),
    ('08. Eight-hour attendance compliance by department', '''
        SELECT d.department_name, COUNT(*) AS recorded_days,
               SUM(CASE WHEN f.is_eight_hour_compliant THEN 1 ELSE 0 END)
                   AS compliant_days,
               ROUND(100.0 * SUM(CASE WHEN f.is_eight_hour_compliant THEN 1 ELSE 0 END)
                   / NULLIF(COUNT(*), 0), 2) AS compliance_pct
        FROM fact_attendance f
        INNER JOIN dim_employee e ON f.employee_id = e.employee_id
        INNER JOIN dim_department d ON e.department_id = d.department_id
        GROUP BY d.department_name
        ORDER BY compliance_pct DESC, d.department_name
    '''),
    ('09. Consecutive absent calendar days (3 or more)', '''
        WITH absence_days AS (
            SELECT employee_id, attendance_date,
                   DATEDIFF(attendance_date, DATE '1970-01-01') -
                   CAST(ROW_NUMBER() OVER
                       (PARTITION BY employee_id ORDER BY attendance_date) AS INT)
                       AS streak_group
            FROM fact_attendance
            WHERE is_absent = true
        ), streaks AS (
            SELECT employee_id, MIN(attendance_date) AS start_date,
                   MAX(attendance_date) AS end_date,
                   COUNT(*) AS consecutive_absent_days
            FROM absence_days
            GROUP BY employee_id, streak_group
        )
        SELECT employee_id, start_date, end_date, consecutive_absent_days
        FROM streaks
        WHERE consecutive_absent_days >= 3
        ORDER BY consecutive_absent_days DESC, employee_id
        LIMIT 20
    '''),
    ('10. Recorded attendance hours per employee by department', '''
        SELECT department_name, total_employees,
               ROUND(total_hours_worked, 2) AS total_hours,
               ROUND(total_hours_worked / NULLIF(total_employees, 0), 2)
                   AS hours_per_employee
        FROM department_summary
        ORDER BY hours_per_employee DESC NULLS LAST, department_name
    '''),
]


def main():
    spark = (SparkSession.builder.appName('HR_Final_Spark_SQL_Analytics')
             .master('local[*]').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        for name, relative_path in VIEWS.items():
            path = BASE / relative_path
            if not path.is_dir():
                raise FileNotFoundError(f'Missing {path}. Run hr_final_silver_gold.py first.')
            spark.read.parquet(str(path)).createOrReplaceTempView(name)
        print('Registered', len(VIEWS), 'Spark SQL temporary views.')
        for title, sql in QUERIES:
            print('\n' + '=' * 72 + '\n' + title + '\n' + '=' * 72)
            spark.sql(sql).show(30, truncate=False)
        employee_count = spark.sql('SELECT COUNT(*) AS n FROM employee_metrics').first()['n']
        department_total = spark.sql('SELECT SUM(total_employees) AS n FROM department_summary').first()['n']
        print('\nEmployee reconciliation:', employee_count, 'vs', department_total)
        assert employee_count == department_total, 'SQL employee reconciliation failed'
        print('PASS: SQL employee reconciliation')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
