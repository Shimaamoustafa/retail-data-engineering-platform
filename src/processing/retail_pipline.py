
import os
import time
import urllib.request
from pathlib import Path

import pandas as pd


# =========================================================
# 1. PROJECT PATHS
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_FILE = PROJECT_ROOT / "data" / "lake" / "bronze" / "raw.csv"

SILVER_FILE = PROJECT_ROOT / "data" / "lake" / "silver" / "silver.csv"

QUARANTINE_FILE = (
    PROJECT_ROOT / "data" / "lake" / "quarantine" / "quarantine.csv"
)

REPORT_FILE = PROJECT_ROOT / "data" / "reports" / "report.csv"


# =========================================================
# 2. PROMETHEUS / PUSHGATEWAY METRICS
# =========================================================

def push_retail_metrics(
    original_rows,
    silver_rows,
    quarantine_rows,
    duration_seconds,
):
    """Send pipeline metrics to Prometheus through Pushgateway."""

    quarantine_ratio = (
        quarantine_rows / original_rows
        if original_rows
        else 0.0
    )

    metrics = {
        "retail_original_rows": original_rows,
        "retail_silver_rows": silver_rows,
        "retail_quarantine_rows": quarantine_rows,
        "retail_quarantine_ratio": quarantine_ratio,
        "retail_pipeline_success": 1,
        "retail_pipeline_duration_seconds": duration_seconds,
    }

    metric_types = {
        "retail_original_rows": "gauge",
        "retail_silver_rows": "gauge",
        "retail_quarantine_rows": "gauge",
        "retail_quarantine_ratio": "gauge",
        "retail_pipeline_success": "gauge",
        "retail_pipeline_duration_seconds": "gauge",
    }

    lines = []

    for metric_name, metric_value in metrics.items():
        lines.append(
            f"# TYPE {metric_name} {metric_types[metric_name]}"
        )
        lines.append(f"{metric_name} {metric_value}")

    body = ("\n".join(lines) + "\n").encode("utf-8")

    # This hostname works when the script runs inside
    # the same Docker network as Pushgateway.
    url = os.getenv(
        "PUSHGATEWAY_URL",
        "http://pushgateway:9091/metrics/job/online_retail_pipeline",
    )

    request = urllib.request.Request(
        url,
        data=body,
        method="PUT",
        headers={
            "Content-Type": "text/plain; version=0.0.4"
        },
    )

    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            print(
                f"Prometheus metrics pushed: HTTP {response.status}"
            )
    except Exception as exc:
        # Monitoring failure should not erase the pipeline outputs
        # or turn a successful data-processing run into a failure.
        print(f"WARNING: Could not push metrics: {exc}")


# =========================================================
# 3. DATA QUALITY REPORT
# =========================================================

def create_quality_report(
    original_df,
    silver_df,
    quarantine_df,
    duration_seconds,
):
    """Create a summary report for the current pipeline run."""

    original_rows = len(original_df)
    silver_rows = len(silver_df)
    quarantine_rows = len(quarantine_df)

    report_data = [
        {
            "metric": "original_rows",
            "value": original_rows,
        },
        {
            "metric": "silver_rows",
            "value": silver_rows,
        },
        {
            "metric": "quarantine_rows",
            "value": quarantine_rows,
        },
        {
            "metric": "quarantine_ratio",
            "value": (
                quarantine_rows / original_rows
                if original_rows
                else 0.0
            ),
        },
        {
            "metric": "silver_duplicates",
            "value": int(silver_df.duplicated().sum()),
        },
        {
            "metric": "silver_missing_values",
            "value": int(silver_df.isna().sum().sum()),
        },
        {
            "metric": "row_count_validation",
            "value": (
                original_rows
                == silver_rows + quarantine_rows
            ),
        },
        {
            "metric": "pipeline_duration_seconds",
            "value": round(duration_seconds, 2),
        },
    ]

    return pd.DataFrame(report_data)


# =========================================================
# 4. MAIN ETL PIPELINE
# =========================================================

def run_pipeline():

    start_time = time.time()

    print("=" * 60)
    print("ONLINE RETAIL DATA PIPELINE STARTED")
    print("=" * 60)

    # -----------------------------------------------------
    # Step 1: Read Bronze data
    # -----------------------------------------------------

    if not BRONZE_FILE.exists():
        raise FileNotFoundError(
            f"Bronze input file not found: {BRONZE_FILE}"
        )

    original_df = pd.read_csv(BRONZE_FILE)

    original_rows = len(original_df)

    print(f"Bronze file: {BRONZE_FILE}")
    print(f"Original rows: {original_rows}")

    if original_rows == 0:
        raise ValueError("Bronze input file is empty.")

    # Keep Bronze unchanged.
    # All transformations are performed on a separate copy.
    df = original_df.copy()

    # -----------------------------------------------------
    # Step 2: Validate required columns
    # -----------------------------------------------------

    required_columns = [
        "InvoiceNo",
        "StockCode",
        "Description",
        "Quantity",
        "InvoiceDate",
        "UnitPrice",
        "CustomerID",
        "Country",
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Required columns are missing: {missing_columns}"
        )

    # -----------------------------------------------------
    # Step 3: Standardize text columns
    # -----------------------------------------------------

    text_columns = [
        "InvoiceNo",
        "StockCode",
        "Description",
        "Country",
    ]

    for column in text_columns:
        df[column] = df[column].astype("string").str.strip()

        # Convert blank strings to missing values.
        df[column] = df[column].replace("", pd.NA)

    # -----------------------------------------------------
    # Step 4: Safely recover missing descriptions
    # -----------------------------------------------------

    # Build a lookup from StockCode to its most common
    # non-missing description. Do not change the source file.

    description_lookup = (
        df.dropna(subset=["StockCode", "Description"])
        .groupby("StockCode")["Description"]
        .agg(lambda values: values.mode().iloc[0])
        .to_dict()
    )

    missing_description = df["Description"].isna()

    df.loc[missing_description, "Description"] = (
        df.loc[missing_description, "StockCode"]
        .map(description_lookup)
    )

    # -----------------------------------------------------
    # Step 5: Convert data types safely
    # -----------------------------------------------------

    # Save the original values so we can identify invalid
    # values rather than silently accepting failed conversions.

    raw_quantity = df["Quantity"].copy()
    raw_unit_price = df["UnitPrice"].copy()
    raw_invoice_date = df["InvoiceDate"].copy()
    raw_customer_id = df["CustomerID"].copy()

    df["Quantity"] = pd.to_numeric(
        df["Quantity"],
        errors="coerce",
    )

    df["UnitPrice"] = pd.to_numeric(
        df["UnitPrice"],
        errors="coerce",
    )

    df["CustomerID"] = pd.to_numeric(
        df["CustomerID"],
        errors="coerce",
    )

    df["InvoiceDate"] = pd.to_datetime(
        df["InvoiceDate"],
        errors="coerce",
    )

    # -----------------------------------------------------
    # Step 6: Build data quality rules
    # -----------------------------------------------------

    reasons = pd.Series(
        "",
        index=df.index,
        dtype="string",
    )

    def add_reason(mask, reason):
        """Add a reason without overwriting earlier failures."""

        mask = mask.fillna(False)

        existing_reason = reasons.loc[mask].fillna("")

        reasons.loc[mask] = existing_reason.where(
            existing_reason.eq(""),
            existing_reason + "; ",
        ) + reason

    # Missing required identifiers.
    add_reason(
        df["InvoiceNo"].isna(),
        "Missing InvoiceNo",
    )

    add_reason(
        df["StockCode"].isna(),
        "Missing StockCode",
    )

    # Missing description after the recovery attempt.
    add_reason(
        df["Description"].isna(),
        "Missing Description",
    )

    # Invalid or missing dates.
    invalid_date = (
        raw_invoice_date.isna()
        | df["InvoiceDate"].isna()
    )

    add_reason(
        invalid_date,
        "Invalid or missing InvoiceDate",
    )

    # Invalid or missing numeric values.
    invalid_quantity = (
        raw_quantity.isna()
        | df["Quantity"].isna()
    )

    add_reason(
        invalid_quantity,
        "Invalid or missing Quantity",
    )

    invalid_unit_price = (
        raw_unit_price.isna()
        | df["UnitPrice"].isna()
    )

    add_reason(
        invalid_unit_price,
        "Invalid or missing UnitPrice",
    )

    # CustomerID can legitimately be missing in this dataset.
    # Only non-empty values that cannot be converted are invalid.
    invalid_customer_id = (
        raw_customer_id.notna()
        & df["CustomerID"].isna()
    )

    add_reason(
        invalid_customer_id,
        "Invalid CustomerID",
    )

    # Business rules used by this project.
    add_reason(
        df["Quantity"].lt(0),
        "Negative Quantity",
    )

    add_reason(
        df["UnitPrice"].le(0),
        "UnitPrice must be greater than zero",
    )

    # Detect duplicate rows in the original input.
    duplicate_rows = df.duplicated(keep="first")

    add_reason(
        duplicate_rows,
        "Duplicate row",
    )

    # -----------------------------------------------------
    # Step 7: Split Silver and Quarantine records
    # -----------------------------------------------------

    rejected_mask = reasons.ne("")

    silver_clean_df = df.loc[~rejected_mask].copy()

    quarantine_df = df.loc[rejected_mask].copy()

    quarantine_df["IssueReason"] = reasons.loc[
        rejected_mask
    ]

    silver_rows = len(silver_clean_df)
    quarantine_rows = len(quarantine_df)

    print(f"Silver rows: {silver_rows}")
    print(f"Quarantine rows: {quarantine_rows}")

    # -----------------------------------------------------
    # Step 8: Data quality validations
    # -----------------------------------------------------

    if silver_rows + quarantine_rows != original_rows:
        raise ValueError(
            "Row count validation failed: "
            "Silver + Quarantine does not equal Bronze."
        )

    if silver_clean_df.duplicated().any():
        raise ValueError(
            "Duplicate records detected in Silver."
        )

    if silver_clean_df["InvoiceDate"].isna().any():
        raise ValueError(
            "Silver contains missing InvoiceDate values."
        )

    if silver_clean_df["Quantity"].isna().any():
        raise ValueError(
            "Silver contains invalid Quantity values."
        )

    if silver_clean_df["UnitPrice"].isna().any():
        raise ValueError(
            "Silver contains invalid UnitPrice values."
        )

    if silver_clean_df["UnitPrice"].le(0).any():
        raise ValueError(
            "Silver contains zero or negative UnitPrice values."
        )

    # -----------------------------------------------------
    # Step 9: Create output directories
    # -----------------------------------------------------

    SILVER_FILE.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    QUARANTINE_FILE.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    REPORT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    # -----------------------------------------------------
    # Step 10: Save Silver and Quarantine
    # -----------------------------------------------------

    silver_clean_df.to_csv(
        SILVER_FILE,
        index=False,
    )

    quarantine_df.to_csv(
        QUARANTINE_FILE,
        index=False,
    )

    print(f"Silver saved: {SILVER_FILE}")
    print(f"Quarantine saved: {QUARANTINE_FILE}")

    # -----------------------------------------------------
    # Step 11: Create and save quality report
    # -----------------------------------------------------

    duration_seconds = time.time() - start_time

    report = create_quality_report(
        original_df=original_df,
        silver_df=silver_clean_df,
        quarantine_df=quarantine_df,
        duration_seconds=duration_seconds,
    )

    report.to_csv(
        REPORT_FILE,
        index=False,
    )

    print(f"Report saved: {REPORT_FILE}")

    # -----------------------------------------------------
    # Step 12: Push metrics after successful validation
    # -----------------------------------------------------

    push_retail_metrics(
        original_rows=original_rows,
        silver_rows=silver_rows,
        quarantine_rows=quarantine_rows,
        duration_seconds=duration_seconds,
    )

    # -----------------------------------------------------
    # Step 13: Final summary
    # -----------------------------------------------------

    print("=" * 60)
    print("PIPELINE COMPLETED SUCCESSFULLY")
    print("=" * 60)

    print(f"Original rows: {original_rows}")
    print(f"Silver rows: {silver_rows}")
    print(f"Quarantine rows: {quarantine_rows}")

    print(
        "Row count validation:",
        silver_rows + quarantine_rows == original_rows,
    )

    print(
        f"Quarantine ratio: "
        f"{quarantine_rows / original_rows:.2%}"
    )

    print(
        f"Duration: {duration_seconds:.2f} seconds"
    )


# =========================================================
# 5. SCRIPT ENTRY POINT
# =========================================================

if __name__ == "__main__":
    run_pipeline()
