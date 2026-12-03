from pathlib import Path
import sys

import duckdb
import pandas as pd


REQUIRED_COLUMNS = ["order_id", "product", "quantity", "unit_price"]
REQUIRED_RETURN_COLUMNS = [
    "return_id",
    "order_id",
    "return_date",
    "return_reason",
]


def run_pipeline(csv_path: Path, database_path: Path) -> tuple[int, int, int]:
    """Load sales data into DuckDB and create a transformed table."""
    sales_data = pd.read_csv(csv_path)

    missing_columns = [
        column for column in REQUIRED_COLUMNS if column not in sales_data.columns
    ]
    if missing_columns:
        raise ValueError(
            f"CSV is missing required columns: {', '.join(missing_columns)}"
        )

    extracted_count = len(sales_data)

    # Transform a copy so the extracted raw data stays unchanged.
    transformed_data = sales_data.copy()
    transformed_data["quantity"] = pd.to_numeric(
        transformed_data["quantity"], errors="raise"
    )
    transformed_data["unit_price"] = pd.to_numeric(
        transformed_data["unit_price"], errors="raise"
    )
    transformed_data["total_amount"] = (
        transformed_data["quantity"] * transformed_data["unit_price"]
    )
    # Left-inclusive bins place 5,000 in Medium and 20,000 in High.
    transformed_data["order_value_category"] = pd.cut(
        transformed_data["total_amount"],
        bins=[float("-inf"), 5_000, 20_000, float("inf")],
        labels=["Low", "Medium", "High"],
        right=False,
    )

    connection = duckdb.connect(str(database_path))
    try:
        connection.register("raw_sales_data", sales_data)
        connection.execute(
            "CREATE OR REPLACE TABLE raw_sales AS "
            "SELECT * FROM raw_sales_data"
        ).fetchall()
        loaded_count = connection.execute(
            "SELECT COUNT(*) FROM raw_sales"
        ).fetchall()[0][0]

        connection.register("transformed_sales_data", transformed_data)
        connection.execute(
            "CREATE OR REPLACE TABLE transformed_sales AS "
            "SELECT * FROM transformed_sales_data"
        ).fetchall()
        transformed_count = connection.execute(
            "SELECT COUNT(*) FROM transformed_sales"
        ).fetchall()[0][0]
    finally:
        connection.close()

    return extracted_count, loaded_count, transformed_count


def run_returns_pipeline(
    csv_path: Path, database_path: Path
) -> tuple[int, int, int]:
    """Load returns data into DuckDB and trim reasons in a transformed copy."""
    returns_data = pd.read_csv(csv_path)

    missing_columns = [
        column
        for column in REQUIRED_RETURN_COLUMNS
        if column not in returns_data.columns
    ]
    if missing_columns:
        raise ValueError(
            "Returns CSV is missing required columns: "
            f"{', '.join(missing_columns)}"
        )

    if returns_data["return_id"].duplicated().any():
        raise ValueError("Returns CSV contains duplicate return_id values")

    extracted_count = len(returns_data)

    # Keep the original return reasons unchanged in raw_returns.
    transformed_returns = returns_data.copy()
    transformed_returns["return_reason"] = (
        transformed_returns["return_reason"].astype("string").str.strip()
    )

    connection = duckdb.connect(str(database_path))
    try:
        connection.register("raw_returns_data", returns_data)
        connection.execute(
            "CREATE OR REPLACE TABLE raw_returns AS "
            "SELECT * FROM raw_returns_data"
        ).fetchall()
        loaded_count = connection.execute(
            "SELECT COUNT(*) FROM raw_returns"
        ).fetchall()[0][0]

        connection.register("transformed_returns_data", transformed_returns)
        connection.execute(
            "CREATE OR REPLACE TABLE transformed_returns AS "
            "SELECT * FROM transformed_returns_data"
        ).fetchall()
        transformed_count = connection.execute(
            "SELECT COUNT(*) FROM transformed_returns"
        ).fetchall()[0][0]
    finally:
        connection.close()

    return extracted_count, loaded_count, transformed_count


def main() -> int:
    project_folder = Path(__file__).parent
    csv_path = project_folder / "sales.csv"
    returns_csv_path = project_folder / "returns.csv"
    database_path = project_folder / "sales.duckdb"

    try:
        extracted, loaded, transformed = run_pipeline(csv_path, database_path)
        returns_extracted, returns_loaded, returns_transformed = (
            run_returns_pipeline(returns_csv_path, database_path)
        )
    except (OSError, ValueError, duckdb.Error) as error:
        print(f"Pipeline failed: {error}", file=sys.stderr)
        return 1

    print(f"Extracted rows: {extracted}")
    print(f"Loaded rows: {loaded}")
    print(f"Transformed rows: {transformed}")
    print(f"Returns extracted rows: {returns_extracted}")
    print(f"Returns loaded rows: {returns_loaded}")
    print(f"Returns transformed rows: {returns_transformed}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())