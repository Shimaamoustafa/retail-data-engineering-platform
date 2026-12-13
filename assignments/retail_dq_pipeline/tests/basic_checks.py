from pathlib import Path
import sys
import pandas as pd

BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.append(str(BASE_DIR / "src"))

from validation import validate_sales


def test_validate_sales_rules():
  sample_df = pd.DataFrame({
      "InvoiceNo": ["500001", "500002", "500003", "500004"],
      "StockCode": ["A1", "A2", "A3", "A4"],
      "Description": ["Item 1", "Item 2", "Item 3", "Item 4"],
      "Quantity": [5, -2, 3, 1],
      "InvoiceDate": pd.to_datetime([
          "2024-01-10 10:00:00",
          "2024-01-10 11:00:00",
          "2024-01-10 12:00:00",
          "2024-01-10 13:00:00",
      ]),
      "UnitPrice": [10.0, 15.0, -5.0, 20.0],
      "CustomerID": pd.Series(
          ["12345", "12346", "12347", pd.NA], dtype="string"
      ),
      "Country": [
          "United Kingdom",
          "United Kingdom",
          "France",
          "Germany",
      ],
  })

  accepted_df, rejected_df, report = validate_sales(sample_df)

  assert len(accepted_df) == 1, f"Expected 1 accepted row, got {len(accepted_df)}"
  assert len(rejected_df) == 3, f"Expected 3 rejected rows, got {len(rejected_df)}"
  assert report["total_rows"] == 4
  assert report["accepted_rows"] == 1
  assert report["rejected_rows"] == 3

  reasons = rejected_df["reject_reason"].tolist()
  assert any("non_positive_quantity" in r for r in reasons)
  assert any("negative_unit_price" in r for r in reasons)
  assert any("null_CustomerID" in r for r in reasons)

  print("All basic validation checks passed successfully!")


if __name__ == "__main__":
  test_validate_sales_rules()