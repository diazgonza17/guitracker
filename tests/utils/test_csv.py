"""Tests for CSV validation, symbol checking, and row building.

`tmp_path` is a pytest fixture: a fresh temp directory, unique per test, cleaned
up automatically. We write small CSV files into it and check how the validator
reacts.
"""
import textwrap
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from utils.assets import Asset
from utils.csv import (
    build_price_rows,
    validate_and_load_csv,
    validate_csv_symbols_against_assets,
)
from utils.errors import ValidationError

SYMBOL_COL = "yfinance_symbol"


def _write_csv(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "prices.csv"
    path.write_text(textwrap.dedent(text).lstrip(), encoding="utf-8")
    return path


def test_valid_csv_is_sorted_and_deduplicated(tmp_path):
    path = _write_csv(tmp_path, """
        as_of_date,price,yfinance_symbol
        2026-01-02,11,AAPL.BA
        2026-01-01,10,AAPL.BA
        2026-01-02,12,AAPL.BA
    """)
    df = validate_and_load_csv(path, symbol_column=SYMBOL_COL)

    # The duplicate (AAPL.BA, 2026-01-02) collapses to the last one (12).
    assert len(df) == 2
    assert list(df["as_of_date"]) == [date(2026, 1, 1), date(2026, 1, 2)]
    assert list(df["price"]) == [10.0, 12.0]


def test_missing_file_raises(tmp_path):
    with pytest.raises(ValidationError):
        validate_and_load_csv(tmp_path / "nope.csv", symbol_column=SYMBOL_COL)


def test_missing_required_column_raises(tmp_path):
    path = _write_csv(tmp_path, """
        as_of_date,price
        2026-01-01,10
    """)
    with pytest.raises(ValidationError):
        validate_and_load_csv(path, symbol_column=SYMBOL_COL)


def test_invalid_date_raises(tmp_path):
    path = _write_csv(tmp_path, """
        as_of_date,price,yfinance_symbol
        not-a-date,10,AAPL.BA
    """)
    with pytest.raises(ValidationError):
        validate_and_load_csv(path, symbol_column=SYMBOL_COL)


def test_non_numeric_price_raises(tmp_path):
    path = _write_csv(tmp_path, """
        as_of_date,price,yfinance_symbol
        2026-01-01,abc,AAPL.BA
    """)
    with pytest.raises(ValidationError):
        validate_and_load_csv(path, symbol_column=SYMBOL_COL)


@pytest.mark.parametrize("bad_price", ["0", "-5"])
def test_non_positive_price_raises(tmp_path, bad_price):
    path = _write_csv(tmp_path, f"""
        as_of_date,price,yfinance_symbol
        2026-01-01,{bad_price},AAPL.BA
    """)
    with pytest.raises(ValidationError):
        validate_and_load_csv(path, symbol_column=SYMBOL_COL)


def test_empty_symbol_raises(tmp_path):
    path = _write_csv(tmp_path, """
        as_of_date,price,yfinance_symbol
        2026-01-01,10,
    """)
    with pytest.raises(ValidationError):
        validate_and_load_csv(path, symbol_column=SYMBOL_COL)


@pytest.mark.parametrize("symbol_column", ["yfinance_symbol", "twelvedata_symbol"])
@pytest.mark.parametrize(
    "symbol_field",
    ["", ",", ',""', ",   "],
    ids=["missing-field", "empty-cell", "quoted-empty-cell", "spaces-only"],
)
def test_invalid_symbol_among_valid_rows_raises(tmp_path, symbol_column, symbol_field):
    path = _write_csv(tmp_path, f"""
        as_of_date,price,{symbol_column}
        2026-01-01,10,AAPL
        2026-01-02,11{symbol_field}
        2026-01-03,12,MSFT
    """)
    with pytest.raises(ValidationError):
        validate_and_load_csv(path, symbol_column=symbol_column)


def test_symbols_not_in_assets_raises():
    by_symbol = {"AAPL.BA": Asset("AAPL", "acc", "ARS", yfinance_symbol="AAPL.BA")}
    with pytest.raises(ValidationError):
        validate_csv_symbols_against_assets(
            ["AAPL.BA", "MISSING.BA"], by_symbol, symbol_column=SYMBOL_COL
        )


def test_symbols_all_present_does_not_raise():
    by_symbol = {"AAPL.BA": Asset("AAPL", "acc", "ARS", yfinance_symbol="AAPL.BA")}
    # Should simply return None without raising.
    assert validate_csv_symbols_against_assets(
        ["AAPL.BA"], by_symbol, symbol_column=SYMBOL_COL
    ) is None


def test_build_price_rows_maps_symbol_to_asset_and_source(tmp_path):
    path = _write_csv(tmp_path, """
        as_of_date,price,yfinance_symbol
        2026-01-01,10.25,AAPL.BA
    """)
    df = validate_and_load_csv(path, symbol_column=SYMBOL_COL)
    by_symbol = {"AAPL.BA": Asset("AAPL", "bullmarket", "ARS", yfinance_symbol="AAPL.BA")}

    rows = build_price_rows(df, by_symbol, symbol_column=SYMBOL_COL)

    assert len(rows) == 1
    row = rows[0]
    assert row.asset_id == "AAPL"
    assert row.account_id == "bullmarket"
    assert row.quote_currency == "ARS"
    assert row.price == Decimal("10.25")
    assert isinstance(row.price, Decimal)
    assert row.source == "yahoo_finance"  # from _SOURCE_MAP
