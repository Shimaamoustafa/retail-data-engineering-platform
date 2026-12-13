from pathlib import Path
import numpy as np
import pandas as pd


def validate_sales(df: pd.DataFrame):
  df = df.copy()
  reasons = np.array([""] * len(df), dtype=object)

  def add_reason(mask: pd.Series, reason_text: str):
    nonlocal reasons
    idx = mask.fillna(False).to_numpy()
    reasons = np.where(
        idx,
        np.where(reasons == "", reason_text, reasons + " | " + reason_text),
        reasons,
    )

  required_cols = [
      "InvoiceNo",
      "StockCode",
      "Quantity",
      "InvoiceDate",
      "UnitPrice",
      "CustomerID",
      "Country",
  ]
  missing = [c for c in required_cols if c not in df.columns]
  if missing:
    raise ValueError(f"Missing required columns: {missing}")

  for col in ["InvoiceNo", "StockCode", "Quantity", "UnitPrice", "CustomerID"]:
    add_reason(df[col].isna(), f"null_{col}")

  add_reason(df.duplicated(), "duplicate_row")
  add_reason(df["Quantity"] <= 0, "non_positive_quantity")
  add_reason(df["UnitPrice"] < 0, "negative_unit_price")
  add_reason(df["InvoiceDate"] > pd.Timestamp.now(), "future_invoice_date")

  df["reject_reason"] = reasons

  accepted_df = df[df["reject_reason"] == ""].drop(columns=["reject_reason"])
  rejected_df = df[df["reject_reason"] != ""]

  report = {
      "total_rows": int(len(df)),
      "accepted_rows": int(len(accepted_df)),
      "rejected_rows": int(len(rejected_df)),
      "rejection_rate_pct": (
          round((len(rejected_df) / len(df)) * 100, 2) if len(df) > 0 else 0.0
      ),
  }

  return accepted_df, rejected_df, report

BASE_DIR = Path(__file__).resolve().parent.parent


def save_validation_outputs(
    accepted_df: pd.DataFrame,
    rejected_df: pd.DataFrame,
    report: dict,
    accepted_path: Path = BASE_DIR / "data" / "accepted" / "accepted_sales.csv",
    rejected_path: Path = BASE_DIR / "data" / "rejected" / "rejected_sales.csv",
    report_path: Path = BASE_DIR / "data" / "logs" / "dq_report.csv",
):
  for p in [accepted_path, rejected_path, report_path]:
    Path(p).parent.mkdir(parents=True, exist_ok=True)

  accepted_df.to_csv(accepted_path, index=False)
  rejected_df.to_csv(rejected_path, index=False)
  pd.DataFrame([report]).to_csv(report_path, index=False)