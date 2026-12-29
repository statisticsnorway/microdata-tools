import logging
import os
import shutil
from datetime import date
from pathlib import Path

import pyarrow
import pytest

from microdata_tools.validation.exceptions import ValidationError
from microdata_tools.validation.steps import data_reader

INPUT_DIR = Path("tests/resources/validation/steps/data_reader")

# We use the csvs below to test csv parsing and value sanitizing only.
# Their rows are not valid under any temporality type, so the temporality
# is picked for its read path alone: EVENT is the one that writes both
# date columns exactly as they appear in the file. STATUS and ACCUMULATED
# add a start_year column, and FIXED empties the stop column, see
# test_fixed_ignores_stop_dates.
EXPECTED_COLUMNS = {
    "unit_id": ["000001", "000002", "000002"],
    "start_epoch_days": [None, 18262, 18262],
    "stop_epoch_days": [18262, 18262, 18262],
}


def _csv_to_table(
    csv_data_path, identifier_data_type, measure_data_type, temporality_type
):
    os.makedirs("tmp", exist_ok=True)
    output_parquet_path = "tmp/tmp.parquet"
    output_sqlite_path = "tmp/tmp.sqlite3.db"
    ds = data_reader.read_and_sanitize_csv_write_sqlite_and_parquet(
        csv_data_path,
        Path(output_parquet_path),
        Path(output_sqlite_path),
        identifier_data_type,
        measure_data_type,
        temporality_type,
    )
    return ds.to_table()


def _parq_to_table(
    tmp_path,
    input_table,
    identifier_data_type,
    measure_data_type,
    temporality_type,
):
    input_path = tmp_path / "input.parquet"
    pyarrow.parquet.write_table(input_table, input_path)
    ds = data_reader.read_and_sanitize_parquet_write_sqlite_and_parquet(
        input_path,
        tmp_path / "output.parquet",
        tmp_path / "output.sqlite3.db",
        identifier_data_type,
        measure_data_type,
        temporality_type,
    )
    return ds.to_table()


def _get_temporal_data(table: pyarrow.Table, temporality_type: str):
    os.makedirs("tmp", exist_ok=True)
    pyarrow.parquet.write_table(table, "tmp/tmp.parquet")
    ds = pyarrow.dataset.dataset("tmp/tmp.parquet")
    return data_reader.get_temporal_data(ds, temporality_type)


def teardown_function():
    try:
        shutil.rmtree("tmp")
    except Exception:
        pass


def test_get_temporal_data():
    table_schema = pyarrow.schema(
        [
            pyarrow.field("start_epoch_days", pyarrow.int16()),
            pyarrow.field("stop_epoch_days", pyarrow.int16()),
        ]
    )
    fixed_dict = {
        "start_epoch_days": [None, None, None, None, None],
        "stop_epoch_days": [None, None, None, None, None],
    }
    event_dict = {
        "start_epoch_days": [1, 2, 3, 1, 5],
        "stop_epoch_days": [2, 3, 4, 2, None],
    }
    accumulated_dict = {
        "start_epoch_days": [1, 2, 3, 1, 1],
        "stop_epoch_days": [2, 3, 4, 2, 5],
    }
    status_dict = {
        "start_epoch_days": [1, 2, 3, 4, 5],
        "stop_epoch_days": [1, 2, 3, 4, 5],
    }
    empty_table = {
        "start_epoch_days": [None, None, None, None, None],
        "stop_epoch_days": [None, None, None, None, None],
    }

    fixed_table = pyarrow.Table.from_pydict(fixed_dict, schema=table_schema)
    assert _get_temporal_data(fixed_table, "FIXED") == {}
    event_table = pyarrow.Table.from_pydict(event_dict, schema=table_schema)
    assert _get_temporal_data(event_table, "EVENT") == {
        "start": "1970-01-02",
        "latest": "1970-01-06",
    }
    accumulated_table = pyarrow.Table.from_pydict(
        accumulated_dict, schema=table_schema
    )
    assert _get_temporal_data(accumulated_table, "ACCUMULATED") == {
        "start": "1970-01-02",
        "latest": "1970-01-06",
    }
    status_table = pyarrow.Table.from_pydict(status_dict, schema=table_schema)
    assert _get_temporal_data(status_table, "STATUS") == {
        "start": "1970-01-02",
        "latest": "1970-01-06",
        "statusDates": [
            "1970-01-02",
            "1970-01-03",
            "1970-01-04",
            "1970-01-05",
            "1970-01-06",
        ],
    }
    with pytest.raises(ValidationError) as e:
        empty_table = pyarrow.Table.from_pydict(
            empty_table, schema=table_schema
        )
        _get_temporal_data(empty_table, "EVENT")
    assert e.value.errors == [
        "Could not read data in third column (Start date). Is this column empty"
        "?"
    ]


def test_fixed_ignores_stop_dates(caplog):
    """
    Stop dates are deperecated for FIXED datasets. A data file that still
    has them is read as if the column were empty, and the producer is
    warned.
    """
    legacy_data_path = INPUT_DIR / "FIXED_DEPRECATED_STOP.csv"
    with caplog.at_level(logging.WARNING):
        table = _csv_to_table(legacy_data_path, "STRING", "STRING", "FIXED")
    assert table.to_pydict() == {
        "unit_id": ["000001", "000002", "000003"],
        "value": ["abc123", "abc123", "abc123"],
        "start_epoch_days": [None, None, None],
        "stop_epoch_days": [None, None, None],
    }
    assert "DEPRECATED" in caplog.text
    assert "#4 column" in caplog.text

    caplog.clear()
    empty_data_path = INPUT_DIR / "FIXED.csv"
    with caplog.at_level(logging.WARNING):
        table = _csv_to_table(empty_data_path, "STRING", "STRING", "FIXED")
    assert table.to_pydict() == {
        "unit_id": ["000001", "000002", "000003"],
        "value": ["abc123", "abc123", "abc123"],
        "start_epoch_days": [None, None, None],
        "stop_epoch_days": [None, None, None],
    }
    assert not caplog.text


def test_sanitize_long():
    long_data_path = INPUT_DIR / "LONG.csv"
    assert _csv_to_table(
        long_data_path, "STRING", "LONG", "EVENT"
    ).to_pydict() == {
        **EXPECTED_COLUMNS,
        "value": [12345, 12345, 12345],
    }
    with pytest.raises(ValidationError) as e:
        invalid_data_path = INPUT_DIR / "LONG_INVALID_VALUE.csv"
        _csv_to_table(invalid_data_path, "STRING", "LONG", "EVENT")
    assert e.value.errors == [
        "In CSV column #1: CSV conversion error to int64: invalid value "
        "'abc123'"
    ]


def test_sanitize_double():
    double_data_path = INPUT_DIR / "DOUBLE.csv"
    assert _csv_to_table(
        double_data_path, "STRING", "DOUBLE", "EVENT"
    ).to_pydict() == {
        **EXPECTED_COLUMNS,
        "value": [12345.12345, 12345.12345, 12345.12345],
    }
    with pytest.raises(ValidationError) as e:
        invalid_data_path = INPUT_DIR / "DOUBLE_INVALID_FORMAT.csv"
        _csv_to_table(invalid_data_path, "STRING", "DOUBLE", "EVENT")
    assert e.value.errors == [
        "In CSV column #1: CSV conversion error to double: invalid value "
        "'12345,12345'"
    ]


def test_sanitize_date():
    date_data_path = INPUT_DIR / "DATE.csv"
    assert _csv_to_table(
        date_data_path, "STRING", "DATE", "EVENT"
    ).to_pydict() == {
        **EXPECTED_COLUMNS,
        "value": [18262, 18262, 18262],
    }
    with pytest.raises(ValidationError) as e:
        invalid_data_path = INPUT_DIR / "DATE_INVALID_VALUE.csv"
        _csv_to_table(invalid_data_path, "STRING", "DATE", "EVENT")
    assert e.value.errors == [
        "In CSV column #1: CSV conversion error to date32[day]: invalid value "
        "'2020-13-01'"
    ]


def test_sanitize_string():
    string_data_path = INPUT_DIR / "STRING.csv"
    assert _csv_to_table(
        string_data_path, "STRING", "STRING", "EVENT"
    ).to_pydict() == {
        **EXPECTED_COLUMNS,
        "value": ["abc123", "abc123", "abc123"],
    }


def test_sanitize_data_invalid_start_stop():
    with pytest.raises(ValidationError) as e:
        invalid_data_path = INPUT_DIR / "STRING_INVALID_START_STOP.csv"
        _csv_to_table(invalid_data_path, "STRING", "STRING", "EVENT")
    assert e.value.errors == [
        "In CSV column #3: CSV conversion error to date32[day]: invalid value "
        "'2020-13-01'"
    ]


def test_sanitize_data_wrong_delimiter():
    with pytest.raises(ValidationError) as e:
        invalid_data_path = INPUT_DIR / "STRING_INVALID_DELIMITER.csv"
        _csv_to_table(invalid_data_path, "STRING", "STRING", "EVENT")
    assert e.value.errors == [
        "CSV parse error: Expected 5 columns, got 1: 000001,abc123,2020-01-01,"
    ]


def test_sanitize_data_empty_file():
    with pytest.raises(ValidationError) as e:
        invalid_data_path = INPUT_DIR / "STRING_EMPTY_FILE.csv"
        _csv_to_table(invalid_data_path, "STRING", "STRING", "EVENT")
    assert e.value.errors == ["Empty CSV file"]


def test_sanitize_data_start_year():
    expected_columns = {
        "unit_id": ["000001", "000002", "000002"],
        "value": ["abc123", "abc123", "abc123"],
        "start_year": ["2019", "2020", "2020"],
    }
    status_data_path = INPUT_DIR / "STRING_STATUS.csv"
    assert _csv_to_table(
        status_data_path, "STRING", "STRING", "STATUS"
    ).to_pydict() == {
        **expected_columns,
        "start_epoch_days": [17897, 18262, 18262],
        "stop_epoch_days": [17897, 18262, 18262],
    }
    accumulated_data_path = INPUT_DIR / "STRING_ACCUMULATED.csv"
    assert _csv_to_table(
        accumulated_data_path, "STRING", "STRING", "ACCUMULATED"
    ).to_pydict() == {
        **expected_columns,
        "start_epoch_days": [17897, 18262, 18262],
        "stop_epoch_days": [18261, 18627, 18627],
    }


def test_parq_missing_cols(tmp_path):
    input_table = pyarrow.table(
        {"unit_id": ["000001"], "value": ["abc123"]},
    )
    with pytest.raises(ValidationError) as e:
        _parq_to_table(tmp_path, input_table, "STRING", "STRING", "EVENT")
    assert e.value.errors == [
        "Parquet file is missing required column(s): start, stop. "
        "Expected columns: unit_id, value, start, stop"
    ]


def test_parq_uncastable(tmp_path):
    input_table = pyarrow.table(
        {
            "unit_id": ["000001"],
            "value": ["abc123"],
            "start": ["not-a-date"],
            "stop": ["2020-01-01"],
        }
    )
    with pytest.raises(ValidationError) as e:
        _parq_to_table(tmp_path, input_table, "STRING", "STRING", "EVENT")
    assert e.value.errors[0].startswith("Failed to parse")


def test_parq_reorders_and_ignores_extra_columns(tmp_path):
    input_table = pyarrow.table(
        {
            "extra": ["x", "y"],
            "stop": pyarrow.array(
                [date(2020, 12, 31), date(2020, 12, 31)], pyarrow.date32()
            ),
            "start": pyarrow.array([None, date(2020, 1, 1)], pyarrow.date32()),
            "value": ["abc123", "abc123"],
            "unit_id": ["000001", "000002"],
        }
    )
    table = _parq_to_table(
        tmp_path, input_table, "STRING", "STRING", "EVENT"
    )
    assert table.to_pydict() == {
        "unit_id": ["000001", "000002"],
        "value": ["abc123", "abc123"],
        "start_epoch_days": [None, 18262],
        "stop_epoch_days": [18627, 18627],
    }


def test_comp_FIXED(tmp_path):
    unit_ids = ["000001", " 000002 ", "000003"]
    values = ["abc123", " abc123 ", "def456"]
    input_table = pyarrow.table(
        {
            "unit_id": unit_ids,
            "value": values,
            "start": pyarrow.array([None] * 3, pyarrow.date32()),
            "stop": pyarrow.array([None] * 3, pyarrow.date32()),
        }
    )
    csv_path = tmp_path / "input.csv"
    csv_path.write_text(
        "".join(f"{u};{v};;;\n" for u, v in zip(unit_ids, values)),
        encoding="utf-8",
    )
    table_csv = _csv_to_table(csv_path, "STRING", "STRING", "FIXED")
    table_parq = _parq_to_table(
        tmp_path, input_table, "STRING", "STRING", "FIXED"
    )
    assert table_csv.to_pydict() == {
        "unit_id": ["000001", "000002", "000003"],
        "value": ["abc123", "abc123", "def456"],
        "start_epoch_days": [None, None, None],
        "stop_epoch_days": [None, None, None],
    }
    assert table_csv == table_parq


def test_comp_STATUS(tmp_path):
    unit_ids = ["000001", " 000002 ", "000002"]
    values = ["abc123", " abc123 ", "def456"]
    dates = [date(2019, 1, 1), date(2020, 1, 1), date(2020, 6, 15)]
    input_table = pyarrow.table(
        {
            "unit_id": unit_ids,
            "value": values,
            "start": pyarrow.array(dates, pyarrow.date32()),
            "stop": pyarrow.array(dates, pyarrow.date32()),
        }
    )
    csv_path = tmp_path / "input.csv"
    csv_path.write_text(
        "".join(
            f"{u};{v};{d.isoformat()};{d.isoformat()};\n"
            for u, v, d in zip(unit_ids, values, dates)
        ),
        encoding="utf-8",
    )
    table_csv = _csv_to_table(csv_path, "STRING", "STRING", "STATUS")
    table_parq = _parq_to_table(
        tmp_path, input_table, "STRING", "STRING", "STATUS"
    )
    assert table_csv.to_pydict() == {
        "unit_id": ["000001", "000002", "000002"],
        "value": ["abc123", "abc123", "def456"],
        "start_epoch_days": [17897, 18262, 18428],
        "stop_epoch_days": [17897, 18262, 18428],
        "start_year": ["2019", "2020", "2020"],
    }
    assert table_csv == table_parq


def test_comp_ACCUMULATED(tmp_path):
    unit_ids = ["000001", " 000002 ", "000002"]
    values = ["abc123", " abc123 ", "def456"]
    starts = [date(2019, 1, 1), date(2020, 1, 1), date(2021, 1, 1)]
    stops = [date(2019, 12, 31), date(2020, 12, 31), date(2021, 12, 31)]
    input_table = pyarrow.table(
        {
            "unit_id": unit_ids,
            "value": values,
            "start": pyarrow.array(starts, pyarrow.date32()),
            "stop": pyarrow.array(stops, pyarrow.date32()),
        }
    )
    csv_path = tmp_path / "input.csv"
    csv_path.write_text(
        "".join(
            f"{u};{v};{start.isoformat()};{stop.isoformat()};\n"
            for u, v, start, stop in zip(unit_ids, values, starts, stops)
        ),
        encoding="utf-8",
    )
    table_csv = _csv_to_table(csv_path, "STRING", "STRING", "ACCUMULATED")
    table_parq = _parq_to_table(
        tmp_path, input_table, "STRING", "STRING", "ACCUMULATED"
    )
    assert table_csv.to_pydict() == {
        "unit_id": ["000001", "000002", "000002"],
        "value": ["abc123", "abc123", "def456"],
        "start_epoch_days": [17897, 18262, 18628],
        "stop_epoch_days": [18261, 18627, 18992],
        "start_year": ["2019", "2020", "2021"],
    }
    assert table_csv == table_parq


def test_comp_EVENT(tmp_path):
    unit_ids = ["000001", " 000002 ", "000003"]
    values = ["abc123", " abc123 ", "def456"]
    # An empty stop date is an ongoing event
    starts = [date(2019, 1, 1), date(2020, 1, 1), date(2019, 1, 1)]
    stops = [date(2019, 12, 31), date(2020, 12, 31), None]
    input_table = pyarrow.table(
        {
            "unit_id": unit_ids,
            "value": values,
            "start": pyarrow.array(starts, pyarrow.date32()),
            "stop": pyarrow.array(stops, pyarrow.date32()),
        }
    )
    csv_path = tmp_path / "input.csv"
    csv_path.write_text(
        "".join(
            f"{u};{v};{start.isoformat() if start else ''};"
            f"{stop.isoformat() if stop else ''};\n"
            for u, v, start, stop in zip(unit_ids, values, starts, stops)
        ),
        encoding="utf-8",
    )
    table_csv = _csv_to_table(csv_path, "STRING", "STRING", "EVENT")
    table_parq = _parq_to_table(
        tmp_path, input_table, "STRING", "STRING", "EVENT"
    )
    assert table_csv.to_pydict() == {
        "unit_id": ["000001", "000002", "000003"],
        "value": ["abc123", "abc123", "def456"],
        "start_epoch_days": [17897, 18262, 17897],
        "stop_epoch_days": [18261, 18627, None],
    }
    assert table_csv == table_parq
