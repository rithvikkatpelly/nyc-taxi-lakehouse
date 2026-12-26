import pytest

from config import Month


def test_month_round_trip():
    month = Month.parse("2024-01")
    assert (month.year, month.month, str(month)) == (2024, 1, "2024-01")
    assert month.file_name == "yellow_tripdata_2024-01.parquet"


@pytest.mark.parametrize("text", ["2024-13", "2024-00", "2024-1", "202401", "2024-01-01", ""])
def test_bad_months_are_rejected(text):
    with pytest.raises(ValueError):
        Month.parse(text)
