"""Behavioral checks for the approved G04 contract; owned by the evaluator."""

from datetime import date

import pytest

from utils.csv import validate_and_load_csv
from utils.errors import ValidationError


COLUMNS = ["yfinance_symbol", "twelvedata_symbol"]


def symbol_for(column):
    return "AAPL.BA" if column == "yfinance_symbol" else "BTC/USD"


def write_csv(tmp_path, column, rows):
    path = tmp_path / "synthetic.csv"
    path.write_text("as_of_date,price," + column + "\n" + rows, encoding="utf-8")
    return path


@pytest.mark.parametrize("column", COLUMNS)
@pytest.mark.parametrize("case", ["V1", "V2", "V3"])
def test_rejects_missing_or_blank_symbols(tmp_path, column, case):
    rows = {
        "V1": "2026-01-01,10,\n",
        "V2": '2026-01-01,10,"   "\n',
        "V3": "2026-01-01,10," + symbol_for(column) + "\n2026-01-02,11,\n",
    }
    path = write_csv(tmp_path, column, rows[case])
    with pytest.raises(ValidationError):
        validate_and_load_csv(path, symbol_column=column)


@pytest.mark.parametrize("column", COLUMNS)
def test_V4_accepts_valid_symbol(tmp_path, column):
    symbol = symbol_for(column)
    path = write_csv(tmp_path, column, "2026-01-01,10," + symbol + "\n")
    result = validate_and_load_csv(path, symbol_column=column)
    assert list(result[column]) == [symbol]
    assert list(result["price"]) == [10]
    assert list(result["as_of_date"]) == [date(2026, 1, 1)]


@pytest.mark.parametrize("column", COLUMNS)
def test_V5_preserves_sorting_and_deduplication(tmp_path, column):
    symbol = symbol_for(column)
    rows = "".join(
        f"{day},{price},{symbol}\n"
        for day, price in [("2026-01-02", 11), ("2026-01-01", 10), ("2026-01-02", 12)]
    )
    result = validate_and_load_csv(write_csv(tmp_path, column, rows), symbol_column=column)
    assert list(result[column]) == [symbol, symbol]
    assert list(result["as_of_date"]) == [date(2026, 1, 1), date(2026, 1, 2)]
    assert list(result["price"]) == [10, 12]
