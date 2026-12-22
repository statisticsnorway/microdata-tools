# pyright: reportAttributeAccessIssue=false
import logging
import os.path
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Generator

import adbc_driver_sqlite.dbapi
import pyarrow
import pyarrow.dataset
import pyarrow.dataset as ds
from pyarrow import ArrowInvalid, compute, csv, parquet

from microdata_tools.validation.exceptions import ValidationError

logger = logging.getLogger()
PARQUET_BATCH_SIZE = 65_536


def _microdata_data_type_to_pyarrow(
    microdata_data_type: str,
) -> pyarrow.lib.DataType:
    if microdata_data_type == "STRING":
        return pyarrow.string()
    elif microdata_data_type == "LONG":
        return pyarrow.int64()
    elif microdata_data_type == "DOUBLE":
        return pyarrow.float64()
    elif microdata_data_type == "DATE":
        return pyarrow.date32()
    else:
        raise ValidationError(
            "Unsupported measure data type",
            errors=[f"Unsupported measure data type: {microdata_data_type}"],
        )


def _microdata_data_type_to_disk_pyarrow(
    microdata_data_type: str,
) -> pyarrow.lib.DataType:
    if microdata_data_type == "STRING":
        return pyarrow.string()
    elif microdata_data_type == "LONG":
        return pyarrow.int64()
    elif microdata_data_type == "DOUBLE":
        return pyarrow.float64()
    elif microdata_data_type == "DATE":
        return pyarrow.int64()
    else:
        raise ValidationError(
            "Unsupported measure data type",
            errors=[f"Unsupported measure data type: {microdata_data_type}"],
        )


def _get_csv_read_options() -> csv.ReadOptions:
    return csv.ReadOptions(
        column_names=["unit_id", "value", "start", "stop", "attributes"]
    )


def _get_csv_convert_options(
    identifier_data_type: str, measure_data_type: str
) -> csv.ConvertOptions:
    identifier_pyarrow_type = _microdata_data_type_to_pyarrow(
        identifier_data_type
    )
    measure_pyarrow_type = _microdata_data_type_to_pyarrow(measure_data_type)
    return csv.ConvertOptions(
        column_types={
            "unit_id": identifier_pyarrow_type,
            "value": measure_pyarrow_type,
            "start": pyarrow.date32(),
            "stop": pyarrow.date32(),
            "attributes": pyarrow.string(),
        }
    )


def _get_parquet_expected_schema(
    identifier_data_type: str, measure_data_type: str
) -> pyarrow.Schema:
    return pyarrow.schema([
        ("unit_id", _microdata_data_type_to_pyarrow(identifier_data_type)),
        ("value", _microdata_data_type_to_pyarrow(measure_data_type)),
        ("start", pyarrow.date32()),
        ("stop", pyarrow.date32()),
    ])


def _process_batch(
    table: pyarrow.Table,
    identifier_data_type: str,
    measure_data_type: str,
    temporality_type: str,
    writer: pyarrow.parquet.ParquetWriter,
    cursor: sqlite3.Cursor,
    conn: sqlite3.Connection,
) -> bool:
    """
    Sanitizes a table with the columns unit_id, value, start and stop
    and writes it to the parquet writer and the sqlite dataset table.
    Returns True if deprecated stop dates were found in a FIXED dataset.
    """
    found_deprecated_stop_dates = False
    unit_id = _sanitize_unit_id(table, identifier_data_type)
    value = _sanitize_value(table, measure_data_type)
    epoch_start = _cast_to_epoch_date(table, "start")
    epoch_stop = _cast_to_epoch_date(table, "stop")
    if temporality_type == "FIXED":
        if epoch_stop.null_count < len(epoch_stop):
            found_deprecated_stop_dates = True
        epoch_stop = _empty_column(epoch_stop)
    columns = [unit_id, value, epoch_start, epoch_stop]
    column_names = [
        "unit_id",
        "value",
        "start_epoch_days",
        "stop_epoch_days",
    ]
    if temporality_type in ["STATUS", "ACCUMULATED"]:
        columns.append(_generate_start_year(table))
        column_names.append("start_year")
    writer.write_table(pyarrow.Table.from_arrays(columns, column_names))

    column_names2 = [
        "unit_id",
        "start_epoch_days",
        "stop_epoch_days",
    ]
    columns2 = [unit_id, epoch_start, epoch_stop]
    cursor.adbc_ingest(
        "dataset",
        pyarrow.Table.from_arrays(columns2, column_names2),
        mode="append",
    )
    conn.commit()
    return found_deprecated_stop_dates


def _warn_deprecated_stop_dates() -> None:
    logger.warning(
        "DEPRECATED: found stop dates in the #4 column of a dataset "
        "with temporalityType FIXED. These dates are ignored, and "
        "support for them will be removed in a future version. Leave "
        "both date columns empty for FIXED datasets."
    )


def _csv_stream_to_sqlite_and_parquet(
    identifier_data_type: str,
    measure_data_type: str,
    temporality_type: str,
    reader: pyarrow.csv.CSVStreamingReader,
    writer: pyarrow.parquet.ParquetWriter,
    conn: sqlite3.Connection,
) -> None:
    with conn.cursor() as cursor:
        found_deprecated_stop_dates = False
        while True:
            try:
                batch = reader.read_next_batch()
            except StopIteration:
                logger.debug("End of file reached for CSV file")
                break
            batch_has_deprecated_stop_dates = _process_batch(
                pyarrow.Table.from_batches([batch]),
                identifier_data_type,
                measure_data_type,
                temporality_type,
                writer,
                cursor,
                conn,
            )
            if batch_has_deprecated_stop_dates:
                found_deprecated_stop_dates = True
        if found_deprecated_stop_dates:
            _warn_deprecated_stop_dates()


def _parquet_stream_to_sqlite_and_parquet(
    identifier_data_type: str,
    measure_data_type: str,
    temporality_type: str,
    reader: pyarrow.parquet.ParquetFile,
    writer: pyarrow.parquet.ParquetWriter,
    conn: sqlite3.Connection,
) -> None:
    with conn.cursor() as cursor:
        found_deprecated_stop_dates = False
        expected = _get_parquet_expected_schema(
            identifier_data_type, measure_data_type
        )
        missing_columns = [
            name
            for name in expected.names
            if name not in reader.schema_arrow.names
        ]
        if missing_columns:
            message = (
                "Parquet file is missing required column(s): "
                f"{', '.join(missing_columns)}. Expected columns: "
                f"{', '.join(expected.names)}"
            )
            raise ValidationError(message, errors=[message])
        for batch in reader.iter_batches(batch_size=PARQUET_BATCH_SIZE):
            table = (
                pyarrow.Table.from_batches([batch])
                .select(expected.names)
                .cast(expected)
            )
            batch_has_deprecated_stop_dates = _process_batch(
                table,
                identifier_data_type,
                measure_data_type,
                temporality_type,
                writer,
                cursor,
                conn,
            )
            if batch_has_deprecated_stop_dates:
                found_deprecated_stop_dates = True
        if found_deprecated_stop_dates:
            _warn_deprecated_stop_dates()


def _build_output_schema(
    identifier_data_type: str,
    measure_data_type: str,
    temporality_type: str,
) -> pyarrow.Schema:
    schema_list = [
        (
            "unit_id",
            _microdata_data_type_to_pyarrow(identifier_data_type),
        ),
        (
            "value",
            _microdata_data_type_to_disk_pyarrow(measure_data_type),
        ),
        ("start_epoch_days", pyarrow.int16()),
        ("stop_epoch_days", pyarrow.int16()),
    ]
    if temporality_type in ["STATUS", "ACCUMULATED"]:
        schema_list.append(("start_year", pyarrow.string()))
    return pyarrow.schema(schema_list)


def _csv_to_sqlite_and_parquet(
    input_csv_path: Path,
    output_parquet_path: Path,
    conn: sqlite3.Connection,
    identifier_data_type: str,
    measure_data_type: str,
    temporality_type: str,
) -> pyarrow.dataset.FileSystemDataset:
    """
    Read a csv into a pyarrow table. The read and convert options
    ensures microdata formatting of the input csv.
    """
    try:
        with csv.open_csv(
            input_csv_path,
            parse_options=csv.ParseOptions(delimiter=";"),
            read_options=_get_csv_read_options(),
            convert_options=_get_csv_convert_options(
                identifier_data_type, measure_data_type
            ),
        ) as reader:
            schema = _build_output_schema(
                identifier_data_type, measure_data_type, temporality_type
            )
            with parquet.ParquetWriter(output_parquet_path, schema) as writer:
                _csv_stream_to_sqlite_and_parquet(
                    identifier_data_type,
                    measure_data_type,
                    temporality_type,
                    reader,
                    writer,
                    conn,
                )
                logger.debug("Done streaming, writing parquet metadata")
        logger.debug("Creating sqlite index ...")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS index_unit_id ON dataset(unit_id)"
        )
        conn.commit()
        return pyarrow.dataset.dataset(output_parquet_path)
    except ArrowInvalid as e:
        raise ValidationError(
            "Error when reading dataset", errors=[str(e)]
        ) from e


def _parquet_to_sqlite_and_parquet(
    input_parquet_path: Path,
    output_parquet_path: Path,
    conn: sqlite3.Connection,
    identifier_data_type: str,
    measure_data_type: str,
    temporality_type: str,
) -> pyarrow.dataset.FileSystemDataset:
    """
    Streams a parquet file to a sanitized output parquet file and a
    sqlite database, and returns the output as a pyarrow dataset.
    """
    try:
        with parquet.ParquetFile(input_parquet_path) as reader:
            schema = _build_output_schema(
                identifier_data_type, measure_data_type, temporality_type
            )
            with parquet.ParquetWriter(output_parquet_path, schema) as writer:
                _parquet_stream_to_sqlite_and_parquet(
                    identifier_data_type,
                    measure_data_type,
                    temporality_type,
                    reader,
                    writer,
                    conn,
                )
                logger.debug("Done streaming, writing parquet metadata")
        logger.debug("Creating sqlite index ...")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS index_unit_id ON dataset(unit_id)"
        )
        conn.commit()
        return pyarrow.dataset.dataset(output_parquet_path)
    except ArrowInvalid as e:
        raise ValidationError(
            "Error when reading dataset", errors=[str(e)]
        ) from e


def _sanitize_unit_id(
    table: pyarrow.Table, identifier_data_type: str
) -> pyarrow.Array:
    """
    Trim leading and trailing whitespace from the unit_id column
    """
    if identifier_data_type == "STRING":
        return compute.utf8_trim(table["unit_id"], " ")
    else:
        return table["unit_id"]


def _sanitize_value(
    table: pyarrow.Table, measure_data_type: str
) -> pyarrow.Array:
    """
    Sanitize the value column depending on the measure_data_type
    """
    if measure_data_type == "STRING":
        return compute.utf8_trim(table["value"], " ")
    elif measure_data_type == "DATE":
        return table["value"].cast(pyarrow.int32()).cast(pyarrow.int64())
    else:
        return table["value"]


def _empty_column(column: pyarrow.ChunkedArray) -> pyarrow.Array:
    """
    Returns an all null column of the same length and type. Used to
    ignore the deprecated stop dates of a FIXED dataset.
    """
    return pyarrow.nulls(len(column), type=column.type)


def _cast_to_epoch_date(
    table: pyarrow.Table, column_name: str
) -> pyarrow.Array:
    """
    Cast column from pyarrow date (YYYY-MM-DD) to unix epoch days.
    """
    return table[column_name].cast(pyarrow.int32()).cast(pyarrow.int16())


def _generate_start_year(table: pyarrow.Table) -> pyarrow.Array:
    """
    Generates a start year array by substringing the "start" column
    with pyarrow dates (YYYY-MM-DD) to a string pyarrow.Array (YYYY)
    """
    return compute.utf8_slice_codeunits(
        table["start"].cast(pyarrow.string()), start=0, stop=4
    )


@contextmanager
def _open_sqlite_db(sqlite_path: Path) -> Generator[sqlite3.Connection]:
    """
    Creates a fresh sqlite database with an empty dataset table
    and yields a connection to it.
    """
    if os.path.exists(sqlite_path):
        os.remove(sqlite_path)
    with adbc_driver_sqlite.dbapi.connect(
        sqlite_path, autocommit=False
    ) as conn:
        conn.execute(
            """CREATE TABLE dataset
               (
                   unit_id          VARCHAR,
                   start_epoch_days INTEGER,
                   stop_epoch_days  INTEGER
               )"""
        )
        conn.commit()
        yield conn


def read_and_sanitize_csv_write_sqlite_and_parquet(
    input_data_path: Path,
    output_parquet_path: Path,
    sqlite_path: Path,
    identifier_data_type: str,
    measure_data_type: str,
    temporality_type: str,
) -> pyarrow.dataset.FileSystemDataset:
    """
    Streams a csv file to a parquet file. Sanitizes values and
    ensures the input csv data follows the requirements for the
    microdata data model.
    """
    with _open_sqlite_db(sqlite_path) as conn:
        logger.debug("Streaming to sqlite and parquet ...")
        filesystem_dataset = _csv_to_sqlite_and_parquet(
            input_data_path,
            output_parquet_path,
            conn,
            identifier_data_type,
            measure_data_type,
            temporality_type,
        )
        logger.debug("Returning FileSystemDataset")
        return filesystem_dataset


def read_and_sanitize_parquet_write_sqlite_and_parquet(
    input_data_path: Path,
    output_parquet_path: Path,
    sqlite_path: Path,
    identifier_data_type: str,
    measure_data_type: str,
    temporality_type: str,
) -> pyarrow.dataset.FileSystemDataset:
    """
    Streams a parquet file to a parquet file. Sanitizes values and
    ensures the input parquet data follows the requirements for the
    microdata data model.
    """
    with _open_sqlite_db(sqlite_path) as conn:
            logger.debug("Streaming to sqlite and parquet ...")
            filesystem_dataset = _parquet_to_sqlite_and_parquet(
                input_data_path,
                output_parquet_path,
                conn,
                identifier_data_type,
                measure_data_type,
                temporality_type,
            )
            logger.debug("Returning FileSystemDataset")
            return filesystem_dataset


def _min_max(
    filesystem_dataset: ds.FileSystemDataset, column: str
) -> tuple[int | None, int | None]:
    min_v: int | None = None
    max_v: int | None = None
    for batch in filesystem_dataset.to_batches(columns=[column]):
        maybe_min, maybe_max = compute.min_max(batch[column]).as_py().values()
        if maybe_min is not None:
            min_v = maybe_min if min_v is None else min(min_v, maybe_min)
        if maybe_max is not None:
            max_v = maybe_max if max_v is None else max(max_v, maybe_max)
    return min_v, max_v


def get_temporal_data(
    dataset: pyarrow.dataset.FileSystemDataset, temporality_type: str
) -> Dict[str, int]:
    """
    Reads the temporal columns of the pyarrow.Table and
    returns a dictionary with information depending on the
    temporality_type of the data.
    """
    temporal_data = {}
    if temporality_type == "FIXED":
        # A FIXED dataset has no dates in its data file. Its temporal
        # coverage is derived from the metadata by the metadata_enricher.
        return temporal_data
    else:
        start_min, start_max = _min_max(dataset, "start_epoch_days")
        stop_min, stop_max = _min_max(dataset, "stop_epoch_days")
        if start_min is None or start_max is None:
            error_string = (
                "Could not read data in third column (Start date)."
                " Is this column empty?"
            )
            raise ValidationError(error_string, errors=[error_string])
        if stop_min is None or stop_max is None:
            error_string = (
                "Could not read data in fourth column (Stop date)."
                " Is this column empty?"
            )
            raise ValidationError(error_string, errors=[error_string])
        min_date = min(
            [date for date in [start_min, stop_min] if date is not None]
        )
        max_date = max(
            [date for date in [start_max, stop_max] if date is not None]
        )
        temporal_data["start"] = (
            datetime(1970, 1, 1) + timedelta(days=min_date)
        ).strftime("%Y-%m-%d")
        temporal_data["latest"] = (
            datetime(1970, 1, 1) + timedelta(days=max_date)
        ).strftime("%Y-%m-%d")

    if temporality_type == "STATUS":
        temporal_data["statusDates"] = [
            (datetime(1970, 1, 1) + timedelta(days=status_days)).strftime(
                "%Y-%m-%d"
            )
            for status_days in compute.unique(
                dataset.to_table(columns=["start_epoch_days"])[
                    "start_epoch_days"
                ]
            ).to_pylist()
        ]
    return temporal_data
