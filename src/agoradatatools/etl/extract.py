import logging
from pathlib import Path

import pandas as pd
import synapseclient
import yaml
from synapseclient.operations import get
from synapseclient.models import query

from agoradatatools.etl.utils import to_async

logger = logging.getLogger(__name__)


def get_entity_as_df(
    syn_id: str,
    source: str,
    syn: synapseclient.Synapse,
    auto_delete: bool = False,
) -> pd.DataFrame:
    """
    1. Creates and logs into synapseclient session (if not provided)
    2. Gets synapse entity from id string (and version number if provided)
    3. Converts data source to pd.Dataframe
    4. If auto_delete, unlinks the local download (tables have no local file)

    Args:
        syn_id (str): Synapse ID of entity to be loaded to df
        source (str): the source of the data to be loaded to df
        syn (synapseclient.Synapse): synapseclient.Synapse session object.
        auto_delete (bool): If True, delete the local download after reading.

    Returns:
        pd.DataFrame: data frame generated from data source provided
    """

    syn_id_version = syn_id.split(".")
    synapse_id = syn_id_version[0]
    version = int(syn_id_version[1]) if len(syn_id_version) > 1 else None

    entity = get(synapse_id=synapse_id, version_number=version, synapse_client=syn)

    if source == "table":
        dataset = read_table_into_df(table_id=syn_id, syn=syn)
    elif source == "csv":
        dataset = read_csv_into_df(csv_path=entity.path)
    elif source == "tsv":
        dataset = read_tsv_into_df(tsv_path=entity.path)
    elif source == "feather":
        dataset = read_feather_into_df(feather_path=entity.path)
    elif source == "json":
        dataset = read_json_into_df(json_path=entity.path)
    elif source == "yaml":
        dataset = read_yaml_into_df(yaml_path=entity.path)
    else:
        raise ValueError("File type not supported.")

    if auto_delete:
        path = None if source == "table" else getattr(entity, "path", None)
        if path:
            try:
                Path(path).unlink()
            except OSError as exc:
                logger.warning("Failed to delete %s: %s", path, exc)
        else:
            logger.info("No local file to delete for %s", syn_id)

    return dataset


get_entity_as_df_async = to_async(get_entity_as_df)
"""Awaitable version of :func:`get_entity_as_df`, for use in notebooks."""


# Compression suffixes that a file name may carry after its file type.
# csv, tsv and json readers do not decompress themselves: pandas picks the
# compression from the end of the file name. Feather and yaml use the same
# suffix only to accept the path. A suffix added here must be one that pandas
# infers.
COMPRESSION_SUFFIXES = (".gz",)


def _assert_path_matches_format(path: str, *file_formats: str) -> None:
    """Raise if path does not end in one of the formats, optionally followed by
    a suffix in COMPRESSION_SUFFIXES.

    name.tsv and name.tsv.gz match format tsv. name.gz does not. name.yaml,
    name.yml, and name.yaml.gz match formats yaml and yml.
    """
    accepted_endings = tuple(
        f".{file_format}{suffix}"
        for file_format in file_formats
        for suffix in ("", *COMPRESSION_SUFFIXES)
    )
    if path.endswith(accepted_endings):
        return
    raise ValueError(
        "Please make sure the source parameter in the configuration for "
        + f"{str(path)} matches the file extension."
    )


def read_csv_into_df(csv_path: str) -> pd.DataFrame:
    """
    Reads provided csv file into dataframe using file path.

    The path must end in .csv, optionally followed by a suffix in
    COMPRESSION_SUFFIXES (for example .csv.gz).

    Args:
        csv_path (str): path to input csv file

    Raises:
        ValueError: If the path does not end that way, raise error indicating
        that the configuration does not match the extension of the file provided

    Returns:
        pd.DataFrame: data frame created from csv file path
    """

    _assert_path_matches_format(csv_path, "csv")
    return pd.read_csv(csv_path, float_precision="round_trip")


def read_tsv_into_df(tsv_path: str) -> pd.DataFrame:
    """
    Reads provided tsv file into dataframe using file path.

    The path must end in .tsv, optionally followed by a suffix in
    COMPRESSION_SUFFIXES (for example .tsv.gz).

    Args:
        tsv_path (str): path to input tsv file

    Raises:
        ValueError: If the path does not end that way, raise error indicating
        that the configuration does not match the extension of the file provided

    Returns:
        pd.DataFrame: data frame created from tsv file path
    """

    _assert_path_matches_format(tsv_path, "tsv")
    return pd.read_csv(tsv_path, sep="\t", float_precision="round_trip")


def read_table_into_df(table_id: str, syn: synapseclient.Synapse) -> pd.DataFrame:
    """
    Reads a Synapse table into a dataframe.

    Args:
        table_id (str): Synapse ID for the Synapse table to be queried
        syn (synapseclient.Synapse): Synapse session object

    Returns:
        pd.DataFrame: data frame created from the Synaspe table query results
    """

    query_string = f"select * from {table_id}"
    return query(query=query_string, synapse_client=syn)


def read_feather_into_df(feather_path: str) -> pd.DataFrame:
    """
    Reads provided feather file into dataframe using file path.

    The path must end in .feather, optionally followed by a suffix in
    COMPRESSION_SUFFIXES (for example .feather.gz). The suffix is an
    extension check only.

    Args:
        feather_path (str): path to input feather file

    Raises:
        ValueError: If the path does not end that way, raise error indicating
        that the configuration does not match the extension of the file provided

    Returns:
        pd.DataFrame: data frame created from feather file path
    """

    _assert_path_matches_format(feather_path, "feather")
    return pd.read_feather(feather_path)


def read_json_into_df(json_path: str) -> pd.DataFrame:
    """
    Reads provided json file into dataframe using file path.

    The path must end in .json, optionally followed by a suffix in
    COMPRESSION_SUFFIXES (for example .json.gz).

    Args:
        json_path (str): path to input json file

    Raises:
        ValueError: If the path does not end that way, raise error indicating
        that the configuration does not match the extension of the file provided

    Returns:
        pd.DataFrame: data frame created from json file path
    """

    _assert_path_matches_format(json_path, "json")
    return pd.read_json(json_path, orient="records")


def read_yaml_into_df(yaml_path: str) -> pd.DataFrame:
    """
    Reads provided YAML file into dataframe using file path.

    This function converts a YAML file (assumed to be a dictionary/mapping) into a DataFrame.
    The behavior depends on the structure of the YAML content:

    - If all values in the YAML are lists: Returns a DataFrame with 'key' and 'items' columns,
      where each list item gets its own row (the DataFrame is exploded). This is useful for
      configurations where each key maps to a list of items.

    - If values are mixed types (dicts, lists, primitives): Returns a DataFrame with 'key' and
      'items' columns, where each key gets one row and the 'items' column contains the entire
      value structure (dict, list, or other) for that key. Transforms can then handle the
      structure as needed.

    Args:
        yaml_path (str): path to input YAML file

    Raises:
        ValueError: If the path does not end in .yaml or .yml, optionally
        followed by a suffix in COMPRESSION_SUFFIXES. The suffix is an
        extension check only.

    Returns:
        pd.DataFrame: data frame created from YAML file path with 'key' and 'items' columns.
                      When all values are lists, one row per list item; otherwise, one row per
                      key with the full value structure in the 'items' column.
    """

    _assert_path_matches_format(yaml_path, "yaml", "yml")

    with open(yaml_path, "r") as f:
        data = yaml.safe_load(f)

    # Convert YAML dictionary to DataFrame with 'key' and 'items' columns
    data_df = pd.DataFrame({"key": list(data.keys()), "items": list(data.values())})

    # Check if all values are lists
    is_list = data_df["items"].apply(lambda x: isinstance(x, list))

    # If all values are lists, explode so each list item gets its own row
    if all(is_list):
        data_df = data_df.explode("items").reset_index(drop=True)

    return data_df
