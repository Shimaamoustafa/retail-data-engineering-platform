
from pathlib import Path

import pandas as pd


# ============================================================
# 1. Project paths
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_FILE = (
    PROJECT_ROOT / "data" / "lake" / "bronze" / "raw.csv"
)

SILVER_FILE = (
    PROJECT_ROOT / "data" / "lake" / "silver" / "silver.csv"
)

QUARANTINE_FILE = (
    PROJECT_ROOT / "data" / "lake" / "quarantine" / "quarantine.csv"
)

REPORT_FILE = (
    PROJECT_ROOT / "data" / "reports" / "report.csv"
)


def run_pipeline():

    # ========================================================
    # 2. Read Bronze without modifying the original data
    # ========================================================

    if not BRONZE_FILE.is_file():
        raise FileNotFoundError(
            f"Bronze file not found: {BRONZE_FILE}"
        )

    df = pd.read_csv(BRONZE_FILE)
    original_rows = len(df)

    required_columns = {
        "InvoiceNo",
        "StockCode",
        "Description",
        "Quantity",
        "InvoiceDate",
        "UnitPrice",
        "CustomerID",
    }

    missing_columns = required_columns - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {sorted(missing_columns)}"
        )

    # ========================================================
    # 3. Data type conversions
    # ========================================================

    df["InvoiceDate"] = pd.to_datetime(
        df["InvoiceDate"],
        errors="coerce",
    )

    df["CustomerID"] = pd.to_numeric(
        df["CustomerID"],
        errors="coerce",
    ).astype("Int64")

    df["Quantity"] = pd.to_numeric(
        df["Quantity"],
        errors="coerce",
    )

    df["UnitPrice"] = pd.to_numeric(
        df["UnitPrice"],
        errors="coerce",
    )

    # ========================================================
    # 4. Recover missing descriptions safely
    # ========================================================

    known_descriptions = df.loc[
        df["Description"].notna(),
        ["StockCode", "Description"],
    ].drop_duplicates()

    description_counts = (
        known_descriptions
        .groupby("StockCode")["Description"]
        .nunique()
    )

    safe_codes = description_counts[
        description_counts == 1
    ].index

    description_map = (
        known_descriptions[
            known_descriptions["StockCode"].isin(safe_codes)
        ]
        .drop_duplicates("StockCode")
        .set_index("StockCode")["Description"]
    )

    silver_df = df.copy()

    missing_description_before_recovery = (
        silver_df["Description"].isna()
    )

    silver_df.loc[
        missing_description_before_recovery,
        "Description",
    ] = (
        silver_df.loc[
            missing_description_before_recovery,
            "StockCode",
        ].map(description_map)
    )

    descriptions_recovered = int(
        (
            missing_description_before_recovery
            & silver_df["Description"].notna()
        ).sum()
    )

    # ========================================================
    # 5. Data quality rules
    # ========================================================

    masks = {
        "Negative UnitPrice": silver_df["UnitPrice"] < 0,
        "Zero UnitPrice - Review": silver_df["UnitPrice"] == 0,
        "Negative Quantity - Review": silver_df["Quantity"] < 0,
        "Null Description": silver_df["Description"].isna(),
        "Invalid InvoiceDate": silver_df["InvoiceDate"].isna(),
        "Invalid Quantity": silver_df["Quantity"].isna(),
        "Invalid UnitPrice": silver_df["UnitPrice"].isna(),
        "Duplicate Row": silver_df.duplicated(keep="first"),
    }

    quarantine_mask = pd.Series(
        False,
        index=silver_df.index,
        dtype=bool,
    )

    for mask in masks.values():
        quarantine_mask |= mask.fillna(False)

    # ========================================================
    # 6. Separate Silver and Quarantine
    # ========================================================

    quarantine_df = silver_df.loc[
        quarantine_mask
    ].copy()

    quarantine_df["IssueReason"] = [
        "; ".join(
            reason
            for reason, mask in masks.items()
            if bool(mask.loc[idx])
        )
        for idx in quarantine_df.index
    ]

    silver_clean_df = silver_df.loc[
        ~quarantine_mask
    ].copy()

    # ========================================================
    # 7. Data quality report
    # ========================================================

    report = pd.DataFrame(
        [
            ("Original Rows", original_rows),
            ("Silver Rows", len(silver_clean_df)),
            ("Quarantine Rows", len(quarantine_df)),
            ("Descriptions Recovered", descriptions_recovered),
            (
                "Descriptions Still Missing After Recovery",
                int(silver_df["Description"].isna().sum()),
            ),
            (
                "Missing CustomerID in Silver",
                int(silver_clean_df["CustomerID"].isna().sum()),
            ),
            (
                "Exact Duplicate Rows",
                int(silver_df.duplicated().sum()),
            ),
            (
                "Negative Quantity",
                int((silver_df["Quantity"] < 0).sum()),
            ),
            (
                "Negative UnitPrice",
                int((silver_df["UnitPrice"] < 0).sum()),
            ),
            (
                "Zero UnitPrice",
                int((silver_df["UnitPrice"] == 0).sum()),
            ),
            (
                "Invalid InvoiceDate",
                int(silver_df["InvoiceDate"].isna().sum()),
            ),
            (
                "Invalid Quantity",
                int(silver_df["Quantity"].isna().sum()),
            ),
            (
                "Invalid UnitPrice",
                int(silver_df["UnitPrice"].isna().sum()),
            ),
            (
                "Negative Quantity with Cancellation Invoice",
                int(
                    (
                        (silver_df["Quantity"] < 0)
                        & silver_df["InvoiceNo"]
                        .astype("string")
                        .str.startswith("C", na=False)
                    ).sum()
                ),
            ),
        ],
        columns=["Metric", "Value"],
    )

    # ========================================================
    # 8. Validate data before saving
    # ========================================================

    if len(silver_clean_df) + len(quarantine_df) != original_rows:
        raise ValueError(
            "Row-count validation failed: "
            "Silver + Quarantine does not equal Bronze."
        )

    if silver_clean_df.duplicated().any():
        raise ValueError(
            "Silver validation failed: duplicate rows found."
        )

    if not quarantine_df.empty:
        if quarantine_df["IssueReason"].isna().any():
            raise ValueError(
                "Quarantine validation failed: missing IssueReason."
            )

    # ========================================================
    # 9. Create output directories
    # ========================================================

    for output_file in (
        SILVER_FILE,
        QUARANTINE_FILE,
        REPORT_FILE,
    ):
        output_file.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

    # ========================================================
    # 10. Save outputs (overwrite, never append)
    # ========================================================

    silver_clean_df.to_csv(
        SILVER_FILE,
        index=False,
    )

    quarantine_df.to_csv(
        QUARANTINE_FILE,
        index=False,
    )

    report.to_csv(
        REPORT_FILE,
        index=False,
    )

    # ========================================================
    # 11. Execution summary
    # ========================================================

    print("=" * 50)
    print("DATA QUALITY PIPELINE COMPLETED")
    print("=" * 50)

    print(f"Original rows: {original_rows:,}")
    print(f"Silver rows: {len(silver_clean_df):,}")
    print(f"Quarantine rows: {len(quarantine_df):,}")

    print(
        "Row-count validation: "
        f"{len(silver_clean_df) + len(quarantine_df) == original_rows}"
    )

    print(f"Silver saved: {SILVER_FILE}")
    print(f"Quarantine saved: {QUARANTINE_FILE}")
    print(f"Report saved: {REPORT_FILE}")

    print("=" * 50)


if __name__ == "__main__":
    run_pipeline()
