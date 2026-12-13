from pathlib import Path
import pandas as pd
import pyodbc

BASE_DIR = Path(__file__).resolve().parent.parent
ACCEPTED_CSV = BASE_DIR / "data" / "accepted" / "accepted_sales.csv"

SERVER = r"DESKTOP-17IH63S"  
DATABASE = "RetailDW"  

def get_connection():
  conn_str = (
      "DRIVER={ODBC Driver 17 for SQL Server};"
      f"SERVER={SERVER};"
      f"DATABASE={DATABASE};"
      "Trusted_Connection=yes;"
  )
  return pyodbc.connect(conn_str, autocommit=False)


def load_staging(cursor, df: pd.DataFrame):
  cursor.execute("TRUNCATE TABLE staging.accepted_sales;")

  insert_sql = """
        INSERT INTO staging.accepted_sales (
            invoice_no, stock_code, description, quantity,
            invoice_date, unit_price, customer_id, country, sales_amount
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """

  rows = [
      (
          str(r["InvoiceNo"]) if pd.notna(r["InvoiceNo"]) else None,
          str(r["StockCode"]) if pd.notna(r["StockCode"]) else None,
          str(r["Description"]) if pd.notna(r["Description"]) else None,
          int(r["Quantity"]) if pd.notna(r["Quantity"]) else None,
          r["InvoiceDate"].to_pydatetime() if pd.notna(r["InvoiceDate"]) else None,
          float(r["UnitPrice"]) if pd.notna(r["UnitPrice"]) else None,
          str(r["CustomerID"]) if pd.notna(r["CustomerID"]) else None,
          str(r["Country"]) if pd.notna(r["Country"]) else None,
          float(r["sales_amount"]) if pd.notna(r["sales_amount"]) else None,
      )
      for _, r in df.iterrows()
  ]

  cursor.fast_executemany = True
  cursor.executemany(insert_sql, rows)


def load_warehouse_star_schema(cursor):
  # 1. dim_date
  cursor.execute("""
        INSERT INTO warehouse.dim_date (date_key, full_date, day, month, year)
        SELECT DISTINCT
            CAST(FORMAT(s.invoice_date, 'yyyyMMdd') AS INT) AS date_key,
            CAST(s.invoice_date AS DATE) AS full_date,
            DAY(s.invoice_date) AS day,
            MONTH(s.invoice_date) AS month,
            YEAR(s.invoice_date) AS year
        FROM staging.accepted_sales s
        WHERE s.invoice_date IS NOT NULL
          AND NOT EXISTS (
              SELECT 1
              FROM warehouse.dim_date d
              WHERE d.date_key = CAST(FORMAT(s.invoice_date, 'yyyyMMdd') AS INT)
          );
    """)

  # 2. dim_customer
  cursor.execute("""
        INSERT INTO warehouse.dim_customer (customer_id)
        SELECT DISTINCT LTRIM(RTRIM(s.customer_id))
        FROM staging.accepted_sales s
        WHERE s.customer_id IS NOT NULL
          AND LTRIM(RTRIM(s.customer_id)) <> ''
          AND NOT EXISTS (
              SELECT 1
              FROM warehouse.dim_customer c
              WHERE c.customer_id = LTRIM(RTRIM(s.customer_id))
          );
    """)

  # 3. dim_product
  cursor.execute("""
        WITH product_src AS (
            SELECT
                LTRIM(RTRIM(stock_code)) AS stock_code,
                MAX(description) AS description
            FROM staging.accepted_sales
            WHERE stock_code IS NOT NULL
              AND LTRIM(RTRIM(stock_code)) <> ''
            GROUP BY LTRIM(RTRIM(stock_code))
        )
        INSERT INTO warehouse.dim_product (stock_code, description)
        SELECT p.stock_code, p.description
        FROM product_src p
        WHERE NOT EXISTS (
            SELECT 1
            FROM warehouse.dim_product dp
            WHERE dp.stock_code = p.stock_code
        );
    """)

  # 4. fact_sales
  cursor.execute("""
        WITH src_fact AS (
            SELECT
                s.invoice_no,
                LTRIM(RTRIM(s.stock_code)) AS stock_code,
                CAST(FORMAT(s.invoice_date, 'yyyyMMdd') AS INT) AS date_key,
                c.customer_key,
                p.product_key,
                s.quantity,
                s.unit_price,
                MAX(COALESCE(s.sales_amount, CAST(s.quantity AS DECIMAL(14,2)) * s.unit_price)) AS sales_amount,
                MAX(s.country) AS country
            FROM staging.accepted_sales s
            JOIN warehouse.dim_date d
                ON d.date_key = CAST(FORMAT(s.invoice_date, 'yyyyMMdd') AS INT)
            JOIN warehouse.dim_customer c
                ON c.customer_id = LTRIM(RTRIM(s.customer_id))
            JOIN warehouse.dim_product p
                ON p.stock_code = LTRIM(RTRIM(s.stock_code))
            GROUP BY
                s.invoice_no,
                LTRIM(RTRIM(s.stock_code)),
                CAST(FORMAT(s.invoice_date, 'yyyyMMdd') AS INT),
                c.customer_key,
                p.product_key,
                s.quantity,
                s.unit_price
        )
        INSERT INTO warehouse.fact_sales (
            invoice_no, stock_code, date_key, customer_key,
            product_key, quantity, unit_price, sales_amount, country
        )
        SELECT
            sf.invoice_no,
            sf.stock_code,
            sf.date_key,
            sf.customer_key,
            sf.product_key,
            sf.quantity,
            sf.unit_price,
            sf.sales_amount,
            sf.country
        FROM src_fact sf
        WHERE NOT EXISTS (
            SELECT 1
            FROM warehouse.fact_sales f
            WHERE f.invoice_no = sf.invoice_no
              AND f.stock_code = sf.stock_code
              AND f.date_key = sf.date_key
              AND f.customer_key = sf.customer_key
              AND f.quantity = sf.quantity
              AND f.unit_price = sf.unit_price
        );
    """)


from datetime import datetime
from pathlib import Path
import pandas as pd
import pyodbc

BASE_DIR = Path(__file__).resolve().parent.parent
ACCEPTED_CSV = BASE_DIR / "data" / "accepted" / "accepted_sales.csv"
REJECTED_CSV = BASE_DIR / "data" / "rejected" / "rejected_sales.csv"

SERVER = r"DESKTOP-17IH63S"  # عدّلي حسب جهازك
DATABASE = "RetailDW"  # عدّلي حسب SSMS


def get_connection():
  conn_str = (
      "DRIVER={ODBC Driver 17 for SQL Server};"
      f"SERVER={SERVER};"
      f"DATABASE={DATABASE};"
      "Trusted_Connection=yes;"
  )
  return pyodbc.connect(conn_str, autocommit=False)


def log_pipeline_run(
    cursor,
    status: str,
    total_rows: int = 0,
    accepted_rows: int = 0,
    rejected_rows: int = 0,
    notes: str = "",
):
  insert_sql = """
        INSERT INTO monitoring.pipeline_runs (
            run_timestamp, status, total_rows, accepted_rows, rejected_rows, notes
        )
        VALUES (?, ?, ?, ?, ?, ?)
    """
  cursor.execute(
      insert_sql,
      (
          datetime.now(),
          status,
          total_rows,
          accepted_rows,
          rejected_rows,
          notes,
      ),
  )


def get_row_counts(accepted_df: pd.DataFrame):
  accepted_count = len(accepted_df)
  rejected_count = (
      sum(1 for _ in open(REJECTED_CSV, encoding="utf-8")) - 1
      if REJECTED_CSV.exists()
      else 0
  )
  rejected_count = max(rejected_count, 0)
  total_count = accepted_count + rejected_count
  return total_count, accepted_count, rejected_count


def load_staging(cursor, df: pd.DataFrame):
  cursor.execute("TRUNCATE TABLE staging.accepted_sales;")

  insert_sql = """
        INSERT INTO staging.accepted_sales (
            invoice_no, stock_code, description, quantity,
            invoice_date, unit_price, customer_id, country, sales_amount
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """

  rows = [
      (
          str(r["InvoiceNo"]) if pd.notna(r["InvoiceNo"]) else None,
          str(r["StockCode"]) if pd.notna(r["StockCode"]) else None,
          str(r["Description"]) if pd.notna(r["Description"]) else None,
          int(r["Quantity"]) if pd.notna(r["Quantity"]) else None,
          r["InvoiceDate"].to_pydatetime() if pd.notna(r["InvoiceDate"]) else None,
          float(r["UnitPrice"]) if pd.notna(r["UnitPrice"]) else None,
          str(r["CustomerID"]) if pd.notna(r["CustomerID"]) else None,
          str(r["Country"]) if pd.notna(r["Country"]) else None,
          float(r["sales_amount"]) if pd.notna(r["sales_amount"]) else None,
      )
      for _, r in df.iterrows()
  ]

  cursor.fast_executemany = True
  cursor.executemany(insert_sql, rows)


def load_warehouse_star_schema(cursor):
  # 1. dim_date
  cursor.execute("""
        INSERT INTO warehouse.dim_date (date_key, full_date, day, month, year)
        SELECT DISTINCT
            CAST(FORMAT(s.invoice_date, 'yyyyMMdd') AS INT) AS date_key,
            CAST(s.invoice_date AS DATE) AS full_date,
            DAY(s.invoice_date) AS day,
            MONTH(s.invoice_date) AS month,
            YEAR(s.invoice_date) AS year
        FROM staging.accepted_sales s
        WHERE s.invoice_date IS NOT NULL
          AND NOT EXISTS (
              SELECT 1
              FROM warehouse.dim_date d
              WHERE d.date_key = CAST(FORMAT(s.invoice_date, 'yyyyMMdd') AS INT)
          );
    """)

  # 2. dim_customer
  cursor.execute("""
        INSERT INTO warehouse.dim_customer (customer_id)
        SELECT DISTINCT LTRIM(RTRIM(s.customer_id))
        FROM staging.accepted_sales s
        WHERE s.customer_id IS NOT NULL
          AND LTRIM(RTRIM(s.customer_id)) <> ''
          AND NOT EXISTS (
              SELECT 1
              FROM warehouse.dim_customer c
              WHERE c.customer_id = LTRIM(RTRIM(s.customer_id))
          );
    """)

  # 3. dim_product
  cursor.execute("""
        WITH product_src AS (
            SELECT
                LTRIM(RTRIM(stock_code)) AS stock_code,
                MAX(description) AS description
            FROM staging.accepted_sales
            WHERE stock_code IS NOT NULL
              AND LTRIM(RTRIM(stock_code)) <> ''
            GROUP BY LTRIM(RTRIM(stock_code))
        )
        INSERT INTO warehouse.dim_product (stock_code, description)
        SELECT p.stock_code, p.description
        FROM product_src p
        WHERE NOT EXISTS (
            SELECT 1
            FROM warehouse.dim_product dp
            WHERE dp.stock_code = p.stock_code
        );
    """)

  # 4. fact_sales
  cursor.execute("""
        WITH src_fact AS (
            SELECT
                s.invoice_no,
                LTRIM(RTRIM(s.stock_code)) AS stock_code,
                CAST(FORMAT(s.invoice_date, 'yyyyMMdd') AS INT) AS date_key,
                c.customer_key,
                p.product_key,
                s.quantity,
                s.unit_price,
                MAX(COALESCE(s.sales_amount, CAST(s.quantity AS DECIMAL(14,2)) * s.unit_price)) AS sales_amount,
                MAX(s.country) AS country
            FROM staging.accepted_sales s
            JOIN warehouse.dim_date d
                ON d.date_key = CAST(FORMAT(s.invoice_date, 'yyyyMMdd') AS INT)
            JOIN warehouse.dim_customer c
                ON c.customer_id = LTRIM(RTRIM(s.customer_id))
            JOIN warehouse.dim_product p
                ON p.stock_code = LTRIM(RTRIM(s.stock_code))
            GROUP BY
                s.invoice_no,
                LTRIM(RTRIM(s.stock_code)),
                CAST(FORMAT(s.invoice_date, 'yyyyMMdd') AS INT),
                c.customer_key,
                p.product_key,
                s.quantity,
                s.unit_price
        )
        INSERT INTO warehouse.fact_sales (
            invoice_no, stock_code, date_key, customer_key,
            product_key, quantity, unit_price, sales_amount, country
        )
        SELECT
            sf.invoice_no,
            sf.stock_code,
            sf.date_key,
            sf.customer_key,
            sf.product_key,
            sf.quantity,
            sf.unit_price,
            sf.sales_amount,
            sf.country
        FROM src_fact sf
        WHERE NOT EXISTS (
            SELECT 1
            FROM warehouse.fact_sales f
            WHERE f.invoice_no = sf.invoice_no
              AND f.stock_code = sf.stock_code
              AND f.date_key = sf.date_key
              AND f.customer_key = sf.customer_key
              AND f.quantity = sf.quantity
              AND f.unit_price = sf.unit_price
        );
    """)


def run_load():
  df = pd.read_csv(ACCEPTED_CSV, parse_dates=["InvoiceDate"])
  df["CustomerID"] = df["CustomerID"].astype("string")
  df["sales_amount"] = (
      df["Quantity"].astype(float) * df["UnitPrice"].astype(float)
  ).round(2)

  total_rows, accepted_rows, rejected_rows = get_row_counts(df)

  conn = get_connection()
  try:
    cursor = conn.cursor()
    load_staging(cursor, df)
    load_warehouse_star_schema(cursor)
    log_pipeline_run(
        cursor,
        status="SUCCESS",
        total_rows=total_rows,
        accepted_rows=accepted_rows,
        rejected_rows=rejected_rows,
        notes="Loaded staging and Star Schema successfully",
    )
    conn.commit()
    print("Loaded staging, Star Schema, and monitoring log successfully.")
  except Exception as exc:
    conn.rollback()
    try:
      cursor = conn.cursor()
      log_pipeline_run(
          cursor,
          status="FAILED",
          total_rows=total_rows,
          accepted_rows=accepted_rows,
          rejected_rows=rejected_rows,
          notes=str(exc)[:1000],
      )
      conn.commit()
    except Exception:
      pass
    raise
  finally:
    conn.close()


if __name__ == "__main__":
  run_load()