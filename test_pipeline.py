from pathlib import Path

import duckdb
import pytest

from pipeline import run_pipeline, run_returns_pipeline


def test_pipeline_loads_six_rows_and_calculates_laptop_total(tmp_path: Path) -> None:
    project_folder = Path(__file__).parent
    csv_path = project_folder / "sales.csv"
    database_path = tmp_path / "sales.duckdb"

    counts = run_pipeline(csv_path, database_path)

    assert counts == (6, 6, 6)

    connection = duckdb.connect(str(database_path), read_only=True)
    try:
        laptop_totals = [
            row[0]
            for row in connection.execute(
                "SELECT total_amount FROM transformed_sales WHERE product = ?",
                ["Laptop"],
            ).fetchall()
        ]
    finally:
        connection.close()

    assert len(laptop_totals) == 1
    assert laptop_totals[0] == pytest.approx(90000)


def test_pipeline_rejects_missing_required_column(tmp_path: Path) -> None:
    csv_path = tmp_path / "invalid.csv"
    database_path = tmp_path / "test.duckdb"

    csv_path.write_text(
        "order_id,product,quantity\n101,Laptop,2\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="unit_price"):
        run_pipeline(csv_path, database_path)


def test_pipeline_rejects_invalid_numeric_value(tmp_path: Path) -> None:
    csv_path = tmp_path / "invalid_numeric.csv"
    database_path = tmp_path / "test.duckdb"

    csv_path.write_text(
        "order_id,product,quantity,unit_price\n"
        "101,Laptop,two,45000\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError):
        run_pipeline(csv_path, database_path)


def test_pipeline_does_not_modify_raw_sales_data(tmp_path: Path) -> None:
    csv_path = tmp_path / "sales.csv"
    database_path = tmp_path / "test.duckdb"

    csv_path.write_text(
        "order_id,product,quantity,unit_price\n"
        "101,Laptop,2,45000\n",
        encoding="utf-8",
    )

    run_pipeline(csv_path, database_path)

    connection = duckdb.connect(str(database_path), read_only=True)
    try:
        columns = [
            row[0]
            for row in connection.execute(
                "DESCRIBE raw_sales"
            ).fetchall()
        ]
        transformed_columns = [
            row[0]
            for row in connection.execute(
                "DESCRIBE transformed_sales"
            ).fetchall()
        ]
    finally:
        connection.close()

    assert "total_amount" not in columns
    assert "total_amount" in transformed_columns


def test_returns_pipeline_preserves_raw_data_and_trims_transformed_reasons(
    tmp_path: Path,
) -> None:
    csv_path = tmp_path / "returns.csv"
    database_path = tmp_path / "returns.duckdb"
    csv_path.write_text(
        "return_id,order_id,return_date,return_reason\n"
        "1,101,2026-11-01, Damaged product \n"
        "2,102,2026-11-02,Wrong item\n",
        encoding="utf-8",
    )

    counts = run_returns_pipeline(csv_path, database_path)

    assert counts == (2, 2, 2)

    connection = duckdb.connect(str(database_path), read_only=True)
    try:
        raw_reasons = connection.execute(
            "SELECT return_reason FROM raw_returns ORDER BY return_id"
        ).fetchall()
        transformed_reasons = connection.execute(
            "SELECT return_reason FROM transformed_returns ORDER BY return_id"
        ).fetchall()
    finally:
        connection.close()

    assert raw_reasons == [(" Damaged product ",), ("Wrong item",)]
    assert transformed_reasons == [("Damaged product",), ("Wrong item",)]


def test_returns_pipeline_rejects_missing_required_column(tmp_path: Path) -> None:
    csv_path = tmp_path / "returns_missing_column.csv"
    database_path = tmp_path / "returns.duckdb"
    csv_path.write_text(
        "return_id,order_id,return_date\n"
        "1,101,2026-11-01\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="return_reason"):
        run_returns_pipeline(csv_path, database_path)


def test_returns_pipeline_rejects_duplicate_return_ids(tmp_path: Path) -> None:
    csv_path = tmp_path / "returns_duplicate_ids.csv"
    database_path = tmp_path / "returns.duckdb"
    csv_path.write_text(
        "return_id,order_id,return_date,return_reason\n"
        "1,101,2026-11-01,Damaged product\n"
        "1,102,2026-11-02,Wrong item\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="duplicate return_id"):
        run_returns_pipeline(csv_path, database_path)