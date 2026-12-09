import pandas as pd

df = pd.read_parquet(
    "output/quality_v2/accepted/employees"
)

df[["employee_id"]].drop_duplicates().to_csv(
    "local_accepted_employee_ids.csv",
    index=False
)

print("Local accepted employees:", df["employee_id"].nunique())