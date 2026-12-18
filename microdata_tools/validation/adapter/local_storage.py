import json
import logging
import os
import shutil
import uuid
from pathlib import Path
from typing import Tuple, Union

from microdata_tools.validation.exceptions import ValidationError

logger = logging.getLogger()


def load_json(filepath: Path) -> dict:
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        logging.error(f"Failed to open file at {filepath}")
        raise e


def write_json(filepath: Path, content: dict) -> None:
    with open(filepath, "w", encoding="utf-8") as json_file:
        json.dump(content, json_file, indent=4, ensure_ascii=False)


def resolve_input_data_path(input_dir: Path, dataset_name: str) -> Path:
    dataset_dir = input_dir / dataset_name
    csv_path = dataset_dir / f"{dataset_name}.csv"
    parquet_path = dataset_dir / f"{dataset_name}.parquet"
    if os.path.exists(csv_path):
        return csv_path
    elif os.path.exists(parquet_path):
        return parquet_path
    else:
        raise ValidationError(
            f"Could not find {dataset_name} in working directory.",
            errors=[
                f"Could not find {dataset_name} in working directory."
            ]
        )


def validate_dataset_json(
    input_dir: Path, dataset_name: str
) -> None:
    dataset_dir = input_dir / dataset_name
    if not os.path.exists(dataset_dir / f"{dataset_name}.json"):
        raise ValidationError(
            f"Could not find {dataset_name}.json in working directory",
            errors=[f"Could not find {dataset_name}.json in working directory"],
        )


def validate_dataset_dir(
    input_dir: Path, dataset_name: str
) -> None:
    dataset_dir = input_dir / dataset_name
    if not dataset_dir.exists():
        raise ValidationError(
            f"Dataset directory {dataset_dir} not found",
            errors=[f"Dataset directory {dataset_dir} not found"],
        )
    csv_path = dataset_dir / f"{dataset_name}.csv"
    parquet_path = dataset_dir / f"{dataset_name}.parquet"
    if not csv_path.exists() and not parquet_path.exists():
        raise ValidationError(
            f"Could not find {dataset_name} in working directory.",
            errors=[
                f"Could not find {dataset_name} in working directory."
            ],
        )
    if csv_path.exists() and parquet_path.exists():
        raise ValidationError(
            f"Working directory contains both csv and parquet files of "
            f"{dataset_name}.",
            errors=[
                f"Working directory contains both csv and parquet files of "
                f"{dataset_name}.",
            ],
        )
    validate_dataset_json(input_dir, dataset_name)


def resolve_working_directory(
    working_directory: Union[str, None],
) -> Tuple[Path, bool]:
    """
    Generates a working directory if a working directory is not supplied.
    Returns a tuple with:
        * The working directory Path
        * True, if directory was generated. False if not.
    """
    if working_directory:
        return Path(working_directory), False
    else:
        generated_working_directory = Path(str(uuid.uuid4()))
        os.mkdir(generated_working_directory)
        return generated_working_directory, True


def clean_up_temporary_files(
    dataset_name: str,
    working_directory: Path,
    delete_working_directory: bool = False,
) -> None:
    generated_files = [
        f"{dataset_name}.parquet",
        f"{dataset_name}.sqlite3.db",
        f"{dataset_name}.json",
    ]
    if delete_working_directory:
        temporary_files = os.listdir(working_directory)
        unknown_files = [
            file for file in temporary_files if file not in generated_files
        ]
        if not unknown_files:
            try:
                shutil.rmtree(working_directory)
            except Exception as e:
                logger.error(
                    "An exception occured while attempting to delete"
                    f"temporary files: {e}"
                )
                raise e
        else:
            for file in generated_files:
                try:
                    os.remove(working_directory / file)
                except FileNotFoundError as e:
                    logger.error(
                        f"Could not find file {file} in working directory "
                        "when attempting to delete temporary files."
                    )
                    raise e
    else:
        for file in generated_files:
            try:
                os.remove(working_directory / file)
            except FileNotFoundError as e:
                logger.error(
                    f"Could not find file {file} in working directory "
                    "when attempting to delete temporary files."
                )
                raise e
