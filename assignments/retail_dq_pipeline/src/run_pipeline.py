from pathlib import Path
import pandas as pd
from validation import save_validation_outputs, validate_sales

BASE_DIR = Path(__file__).resolve().parent.parent
standardized_path = BASE_DIR / "data" / "standardized" / "standardized_sales.csv"

df = pd.read_csv(standardized_path, parse_dates=["InvoiceDate"])
df["CustomerID"] = df["CustomerID"].astype("string")

accepted_df, rejected_df, report = validate_sales(df)
save_validation_outputs(accepted_df, rejected_df, report)

print("Validation completed successfully.")
print("Report:", report)