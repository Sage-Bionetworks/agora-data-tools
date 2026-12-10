import json
import os

import numpy as np
import pandas as pd
from synapseclient.models import Activity, File, Folder, UsedEntity
from synapseclient import Synapse
from typing import Any, List, Dict

from agoradatatools.etl.utils import normalize_null_values, parse_synapse_id_version


class NumpyEncoder(json.JSONEncoder):
    """Special json encoder for numpy types"""

    def default(self, obj):
        if isinstance(obj, np.integer):
            return int(obj)
        elif isinstance(obj, np.floating):
            return float(obj)
        elif isinstance(obj, np.ndarray):
            return obj.tolist()
        return super().default(obj)


def create_temp_location(staging_path: str):
    """Creates a temporary location to store the json files.
        Does nothing if directory already exists.

    Args:
        staging_path (str): path to directory to be created
    """
    try:
        os.makedirs(staging_path, exist_ok=True)
    except FileExistsError:
        return


def remove_non_values(d: dict) -> dict:
    """Given a dictionary, remove all keys whose values are null.
    Values can be of a few types: a dict, a list, None/NaN, and a regular element - such as str or number;
    each one of the cases is handled separately, if a key contains a list, the list can contain elements,
    or nested dicts.  The same goes for dictionaries.

    Args:
        d (dict): input dictionary to be cleaned

    Returns:
        dict: final cleaned dictionary which has had null values removed
    """
    cleaned_dict = {}

    for key, value in d.items():
        # case 1: dict
        if isinstance(value, dict):
            nested_dict = remove_non_values(value)
            if len(nested_dict.keys()) > 0:
                cleaned_dict[key] = nested_dict
        # case 2: list
        elif isinstance(
            value, list
        ):  # was missing elif before - was just if and was breaking the recursion
            for i, elem in enumerate(value):  # value is a list
                if isinstance(elem, dict):
                    value[i] = remove_non_values(elem)
                    if value[i] == {}:
                        value.pop(i)
                cleaned_dict[key] = value
        # case 3: None/NaN
        elif pd.isna(value) or value is None:
            continue
        # case 4: regular element
        elif value is not None:
            cleaned_dict[key] = value

    return cleaned_dict


def load(
    file_path: str, provenance: list[str], destination: str, syn: Synapse
) -> tuple[str, int]:
    """Reads file to be loaded into Synapse
    :param syn: synapse object
    :return: synapse id of the file loaded into Synapse.  Returns None if it
    fails

    Args:
        file_path (str): Path of the file to be loaded into Synapse
        provenance (list[str]): Array of files that originate the one being loaded
        destination (str): Location where the file should be loaded in Synapse
        syn (synapseclient.Synapse): synapseclient session.

    Returns:
        tuple[str, int]: Returns a tuple of the name fo the file and the version number.
    """
    used = [
        UsedEntity(target_id=target_id, target_version_number=version)
        for target_id, version in (
            parse_synapse_id_version(syn_id) for syn_id in provenance
        )
    ]

    activity = Activity(used=used)
    file = File(path=file_path, activity=activity, force_version=False)
    file = file.store(parent=Folder(id=destination), synapse_client=syn)
    return (file.id, file.version_number)


def df_to_json(data_as_df: pd.DataFrame, staging_path: str, filename: str) -> str:
    """Converts a data frame into a json file.

    Args:
        data_as_df (pd.DataFrame): DataFrame to be converted to JSON
        staging_path (str): Path to staging directory
        filename (str): name of JSON file to be created

    Returns:
       str: Returns a string containing the name of the new JSON file
    """

    data_as_df = normalize_null_values(data_as_df)
    df_as_dict = data_as_df.to_dict(orient="records")
    temp_json = open(os.path.join(staging_path, filename), "w+")
    json.dump(df_as_dict, temp_json, cls=NumpyEncoder, indent=2)
    temp_json.close()
    return temp_json.name


def _cast_whole_number_floats_to_int64(df: pd.DataFrame) -> pd.DataFrame:
    """Casts float columns that only hold whole numbers to nullable Int64.

    A nullable integer field that has round-tripped through JSON (which has no way to
    represent "integer with nulls") arrives as a float64 column, e.g. 2009.0/NaN instead of
    2009/<NA>. Casting it to Int64 lets it export as "2009" rather than "2009.0".

    A float column is cast only if it has at least one non-null value, every non-null value
    is a whole number, and every non-null value fits in a signed 64-bit integer. Columns
    with genuine fractional values (e.g. correlation scores), all-null columns, and columns
    with any value out of the Int64 range (e.g. 1e20) are left as they are, since casting
    the last of these would raise. Non-float columns are never changed.

    Args:
        df: The DataFrame to cast. It isn't modified.

    Returns:
        pd.DataFrame: A copy of df with the qualifying float columns cast to Int64.
    """
    df = df.copy()
    for column in df.columns:
        if pd.api.types.is_float_dtype(df[column]):
            non_null = df[column].dropna()
            if (
                not non_null.empty
                and (non_null % 1 == 0).all()
                and (non_null >= -(2**63)).all()
                and (non_null < 2**63).all()
            ):
                df[column] = df[column].astype("Int64")
    return df


def _join_list_cells(df: pd.DataFrame) -> pd.DataFrame:
    """Joins list-valued cells into comma-separated strings.

    Each list cell becomes its items joined with "," (e.g. ['A', 'B'] -> "A,B"), instead of
    being written to a csv as its Python list representation. Cells that aren't lists are
    left as they are, and columns with no list cells aren't touched at all.

    Args:
        df: The DataFrame to convert. It isn't modified.

    Returns:
        pd.DataFrame: A copy of df with every list cell joined into a string.
    """
    df = df.copy()
    # Only touch columns that actually contain list values, rather than mapping over the
    # whole DataFrame: df.map() does not preserve nullable extension dtypes (e.g. "Int64"),
    # silently coercing them back to float64 (and reintroducing a trailing ".0" on export)
    # even for columns that never contained a list in the first place.
    for column in df.columns:
        if df[column].apply(lambda cell: isinstance(cell, list)).any():
            df[column] = df[column].apply(
                lambda cell: ",".join(map(str, cell))
                if isinstance(cell, list)
                else cell
            )
    return df


def df_to_csv(df: pd.DataFrame, staging_path: str, filename: str) -> str:
    """Converts a data frame into a csv file.

    Before writing, float columns that only hold whole numbers are cast to nullable Int64
    (see _cast_whole_number_floats_to_int64), so nullable integers that round-tripped
    through JSON export as "2009" rather than "2009.0". List-valued cells are then joined
    into comma-separated strings (see _join_list_cells), e.g. ['A', 'B'] -> "A,B".

    Args:
        df (pd.DataFrame): DataFrame to be converted to a csv file
        staging_path (str): Path to staging directory
        filename (str): name of csv file to be created

    Returns:
        str: Returns a string containing the name of the new CSV file
    """

    df = _cast_whole_number_floats_to_int64(df)
    df = _join_list_cells(df)

    temp_csv = open(os.path.join(staging_path, filename), "w+")
    df.to_csv(path_or_buf=temp_csv, index=False)
    temp_csv.close()
    return temp_csv.name


def dict_to_json(data_as_dict: dict, staging_path: str, filename: str) -> str:
    """Converts a data dictionary into a JSON file.

    Args:
        data_as_dict (dict): Dictionary to be converted to a JSON file
        staging_path (str): Path to staging directory
        filename (str): name of JSON file to be created

    Returns:
        str: Returns a string containing the name of the new JSON file
    """

    output = [  # TODO explore the df.to_dict() function for this case
        {
            d: remove_non_values(v) if isinstance(v, dict) else v
            for d, v in data_as_dict.items()
        }
    ]
    temp_json = open(os.path.join(staging_path, filename), "w+")
    json.dump(output, temp_json, cls=NumpyEncoder, indent=2)
    temp_json.close()
    return temp_json.name


def list_to_json(
    data_as_list: List[Dict[str, Any]], staging_path: str, filename: str
) -> str:
    """Converts a data list into a JSON file.

    Args:
        data_as_list (list): List to be converted to a JSON file
        staging_path (str): Path to staging directory
        filename (str): name of JSON file to be created

    Returns:
        str: Returns a string containing the name of the new JSON file
    """

    with open(os.path.join(staging_path, filename), "w+") as temp_json:
        json.dump(data_as_list, temp_json, cls=NumpyEncoder, indent=2)
    return os.path.join(staging_path, filename)
