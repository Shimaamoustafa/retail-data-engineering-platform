from pathlib import Path
import numpy as np
import pandas as pd

BASE_DIR = Path(__file__).resolve().parent.parent
df=pd.read_csv(r"E:\DEPI 5\Project\Retail Project-20261205T104040Z-1-001\Retail Project\retail_dq_pipeline\data\raw\Online_Retail.csv")
print(df.head())
print(df.info())
df["InvoiceDate"] = pd.to_datetime(
    df["InvoiceDate"], format="mixed", errors="coerce"
)
s = pd.to_numeric(df["CustomerID"], errors="coerce").astype("Int64")
df["CustomerID"] = s.astype("string")
print(df["CustomerID"].head(10))
print(df["CustomerID"].isna().sum())
df.info()
errors = []

before_qty = df["Quantity"].notna().sum()
df["Quantity"] = pd.to_numeric(df["Quantity"], errors="coerce")
failed_qty = int(before_qty - df["Quantity"].notna().sum())

if failed_qty > 0:
  errors.append(f"Failed to convert {failed_qty} values in Quantity to numeric.")
before_price = df["UnitPrice"].notna().sum()
df["UnitPrice"] = pd.to_numeric(df["UnitPrice"], errors="coerce")
failed_price = int(before_price - df["UnitPrice"].notna().sum())

if failed_price > 0:
  errors.append(
      f"Failed to convert {failed_price} values in UnitPrice to numeric."
  )
  # Assuming df["InvoiceDate"] was converted with pd.to_datetime(..., format="mixed", errors="coerce")
failed_dates = int(df["InvoiceDate"].isna().sum())

if failed_dates > 0:
  errors.append(
      f"Failed to convert {failed_dates} values in InvoiceDate to datetime."
  )
  from pathlib import Path

log_file = Path(
    r"E:\SHAYMAA\DEPI 5\Projects\retail_dq_pipeline\data\logs\ingestion_errors.log"
)
log_file.parent.mkdir(parents=True, exist_ok=True)

with open(log_file, "w", encoding="utf-8") as f:
  if errors:
    f.write("\n".join(errors) + "\n")
  else:
    f.write("No type conversion errors found.\n")

standardized_file = (
    BASE_DIR / "data" / "standardized" / "standardized_sales.csv"
)
standardized_file.parent.mkdir(parents=True, exist_ok=True)

df.to_csv(standardized_file, index=False)
print("Saved standardized data successfully. Shape:", df.shape)   