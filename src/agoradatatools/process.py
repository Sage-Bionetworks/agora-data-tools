import logging
import warnings
from collections import defaultdict
from typing import Optional, Union, Dict, Any, List
import inspect
from pathlib import Path
import synapseclient
from pandas import DataFrame
from typer import Argument, BadParameter, Option, Typer

from agoradatatools.errors import ADTDataProcessingError, ADTDataValidationError
from agoradatatools.etl import extract, load, transform, utils, validate
from agoradatatools.expand import assert_no_unexpanded_folders, expand_and_write
from agoradatatools.gx import GreatExpectationsRunner
from agoradatatools.logs import log_time
from agoradatatools.reporter import ADTGXReporter, DatasetReport
from agoradatatools.constants import Platform
from synapseclient.models import Folder

logger = logging.getLogger(__name__)

DATA_MANIFEST_FILENAME = "data_manifest.csv"
# Used when the config doesn't set `staging_path`.
DEFAULT_STAGING_PATH = "./staging"
SUPPORTED_FINAL_FORMATS = ("json", "csv")


def check_provenance_id_file_id_consistency(
    provenance_ids: list[str], file_ids: list[str]
) -> None:
    """Check that provenance IDs in config are consistent with file IDs.
    If file id and provenance id share the same base id, their versions must match.

    Args:
        provenance_ids: List of provenance IDs defined in the configuration (after flattening)
        file_ids: List of file IDs defined in the configuration

    Raises:
        ValueError: If any provenance ID has different version than the corresponding file ID

    Example:
        file_ids = ["syn123.4", "syn456.2"]
        provenance_ids = ["syn123.4", "syn789.1"]  # OK - syn123 versions match
        provenance_ids = ["syn123.5", "syn789.1"]  # ERROR - syn123 versions differ
    """
    if not provenance_ids:
        return
    # Build a mapping of base ID to full ID(s) for file IDs
    file_id_map = defaultdict(set)
    for file_id in file_ids:
        base_id = file_id.split(".")[0]
        file_id_map[base_id].add(file_id)

    # Raise error if any provenance ID has different version than the corresponding file ID
    for prov_id in provenance_ids:
        base_id = prov_id.split(".")[0]
        if base_id in file_id_map:
            if prov_id not in file_id_map[base_id]:
                file_versions_str = ", ".join(sorted(file_id_map[base_id]))
                raise ValueError(
                    f"Version mismatch: Provenance ID '{prov_id}' conflicts with "
                    f"file ID(s) '{file_versions_str}'. When the same Synapse entity "
                    f"appears in both provenance and files, their versions must match."
                )


def get_provenance_ids(
    dataset_obj: Dict[str, Any], dataset_name: str, file_ids: list[str]
) -> list[str]:
    """Get combined provenance IDs from config and file IDs.

    Args:
        dataset_obj: Dataset configuration object
        dataset_name: Name of the dataset
        file_ids: List of file IDs defined in the configuration

    Returns:
        Combined list of provenance IDs (file IDs + config provenance)
    """
    provenance = dataset_obj[dataset_name].get("provenance", [])
    flattened_provenance = set()

    if provenance:
        if not isinstance(provenance, list):
            raise ValueError(f"Provenance for dataset '{dataset_name}' must be a list")
        for item in provenance:
            if isinstance(item, list):
                flattened_provenance.update(item)
            elif isinstance(item, str):
                flattened_provenance.add(item)
        provenance_ids = set(file_ids).union(flattened_provenance)
        check_provenance_id_file_id_consistency(
            provenance_ids=list(flattened_provenance), file_ids=file_ids
        )
    else:
        provenance_ids = file_ids

    return list(provenance_ids)


def apply_custom_transformations(
    datasets: Dict[str, Any],
    dataset_name: str,
    dataset_obj: Dict[str, Any],
) -> Union[DataFrame, Dict[str, Any], List[Dict[str, Any]], None]:
    """Apply custom transformations to the dataset based on the provided function names and parameters.

    Args:
        datasets (dict): datasets to be transformed
        dataset_name (str): name of the datasets
        dataset_obj (dict): dataset object from the configuration file

    Returns:
        Union[DataFrame, dict, None]: result of transformation.
    """
    function_info = dataset_obj.get("custom_transformations", "")
    if (
        not isinstance(datasets, dict)
        or not isinstance(dataset_name, str)
        or not function_info
    ):
        if not function_info:
            warnings.warn(
                f"No custom transformation function provided for dataset {dataset_name}. Skipping."
            )
        return None
    if isinstance(function_info, str):
        function_name = function_info
        config_defined_params = {}
    else:
        # Retrieve the function name and its parameters
        # Assumes a single function in the dictionary
        if not isinstance(function_info, dict):
            raise TypeError(
                f"Custom transformation in the config for dataset '{dataset_name}' should be mapped to a function name "
                f"with custom parameters if needed. Received: {type(function_info).__name__}."
            )
        if len(function_info.items()) != 1:
            warnings.warn(
                "Please provide a single custom transformation function in the configuration file. Only the first function will be used if multiple are provided."
            )
        function_name, config_defined_params = next(iter(function_info.items()))
    if not hasattr(transform, function_name):
        raise AttributeError(
            f"Function {function_name} not found in the transform module. Please provide the correct function name."
        )

    retrieved_function = getattr(transform, function_name)
    function_params = inspect.signature(retrieved_function).parameters

    standard_params = {
        "df": datasets.get(dataset_name, DataFrame()),
        "datasets": datasets,
        "dataset_name": dataset_name,
    }
    new_standard_params = {
        k: v for k, v in standard_params.items() if k in function_params
    }

    # Holds all the parameters to be passed to the transformation function
    combined_params = {**new_standard_params, **config_defined_params}
    return retrieved_function(**combined_params)


def upload_dataversion_metadata(
    syn: synapseclient.Synapse,
    file_id: str,
    file_version: str,
    staging_path: str,
    destination: str,
    team_images_id: Optional[str] = None,
) -> None:
    """Uploads dataversion.json file to Synapse with metadata about the manifest file.
    Model-AD runs do not have a team_images_id, which will be left out of the dataversion.json file.

    Args:
        syn (synapseclient.Synapse): Synapse client session
        file_id (str): Synapse ID of the manifest file
        file_version (str): Version number of the manifest file
        staging_path (str): Path to the staging directory
        destination (str): Synapse ID of the destination folder
        team_images_id (str, optional): Synapse ID of the team_images folder if provided. Defaults to None.
    """
    dataversion_dict = {
        "data_file": file_id,
        "data_version": file_version,
    }
    if team_images_id:
        dataversion_dict["team_images_id"] = team_images_id

    dataversion_json_path = load.dict_to_json(
        data_as_dict=dataversion_dict,
        staging_path=staging_path,
        filename="dataversion.json",
    )
    load.load(
        file_path=dataversion_json_path,
        provenance=[file_id],
        destination=destination,
        syn=syn,
    )


def _find_dataset(
    config: dict[str, Any], dataset_name: str
) -> dict[str, dict[str, Any]]:
    """Finds a dataset entry in a processing config.

    Args:
        config (dict): Processing config, as returned by `utils._get_config`.
        dataset_name (str): Name of the dataset to find.

    Returns:
        The dataset entry, a single-key dict of the form {<dataset_name>: <dataset_config>}.

    Raises:
        ValueError: If no dataset in the config has the given name.
    """
    for dataset in config["datasets"]:
        if dataset_name in dataset:
            return dataset
    raise ValueError(f"Dataset '{dataset_name}' was not found in the config.")


def _get_gx_nested_columns(dataset_obj: dict[str, dict[str, Any]]) -> list[str] | None:
    """Gets the columns that must be converted to JSON strings before GX validation.

    Args:
        dataset_obj (dict): A dataset entry from the config, {<dataset_name>: <dataset_config>}.

    Returns:
        The dataset's `gx_nested_columns`, or None if the dataset doesn't set them.
    """
    dataset_name = next(iter(dataset_obj))
    return dataset_obj[dataset_name].get("gx_nested_columns")


def _write_output(
    transform_result: DataFrame | dict | list,
    final_format: str,
    staging_path: str,
    filename: str,
    dataset_name: str,
) -> str:
    """Writes a transform result to staging_path in final_format.

    A csv can only be written from a DataFrame, so a dict or list result raises. For json,
    each result type has its own writer.

    Args:
        transform_result: The dataset's transform result.
        final_format: The dataset's final_format, "json" or "csv". Other values are rejected
            earlier, in process_dataset.
        staging_path: Path to the staging directory.
        filename: Name of the output file.
        dataset_name: The dataset's name, used in error messages.

    Returns:
        str: Path to the written file.

    Raises:
        ADTDataProcessingError: If final_format is "csv" and transform_result is a dict
            or list.
    """
    if final_format == "csv":
        if isinstance(transform_result, (dict, list)):
            raise ADTDataProcessingError(
                f"Dataset '{dataset_name}' has final_format 'csv' but its transform produced a "
                f"{type(transform_result).__name__}, which is not currently supported."
            )
        return load.df_to_csv(
            df=transform_result, staging_path=staging_path, filename=filename
        )

    # final_format is "json": process_dataset checks SUPPORTED_FINAL_FORMATS before this.
    if isinstance(transform_result, dict):
        return load.dict_to_json(
            data_as_dict=transform_result, staging_path=staging_path, filename=filename
        )
    if isinstance(transform_result, list):
        return load.list_to_json(
            data_as_list=transform_result, staging_path=staging_path, filename=filename
        )
    return load.df_to_json(
        data_as_df=transform_result, staging_path=staging_path, filename=filename
    )


@log_time(func_name="process_dataset", logger=logger)
def process_dataset(
    dataset_obj: dict,
    staging_path: str,
    gx_folder: str,
    syn: synapseclient.Synapse,
    upload: bool = True,
    skip_gx: bool = False,
) -> DatasetReport | None:
    """Takes in a dataset from the configuration file and passes it through the ETL process

    Args:
        dataset_obj (dict): A dataset defined in the configuration file
        staging_path (str): Staging path
        gx_folder (str): Synapse ID of the folder where Great Expectations reports should be uploaded
        syn (synapseclient.Synapse): synapseclient.Synapse session.
        upload (bool, optional): Whether or not to upload the data to Synapse. Defaults to True.
        skip_gx (bool, optional): If True, skips GX validation even when the dataset has
            `gx_enabled: true` in the config. Defaults to False.

    Returns:
        None if GX is not enabled or is skipped. Otherwise, a DatasetReport object.
    """
    dataset_name = next(iter(dataset_obj))
    final_format = dataset_obj[dataset_name]["final_format"]

    if final_format not in SUPPORTED_FINAL_FORMATS:
        raise ADTDataProcessingError(
            f"Dataset '{dataset_name}' has final_format '{final_format}', which is not "
            f"one of the currently supported formats: {', '.join(SUPPORTED_FINAL_FORMATS)}."
        )

    dataset_report = DatasetReport(data_set=dataset_name)
    file_ids = []

    raw_entities = {}
    schemas = {}
    for entity in dataset_obj[dataset_name]["files"]:
        entity_id = entity["id"]
        entity_format = entity["format"]
        entity_name = entity["name"]
        file_ids.append(entity_id)

        syn_entity = extract.download_entity(syn_id=entity_id, syn=syn)
        df = extract.entity_to_df(
            entity=syn_entity, syn_id=entity_id, source=entity_format, syn=syn
        )
        if entity.get("auto_delete", False):
            extract.delete_cached_download(
                entity=syn_entity, syn_id=entity_id, source=entity_format, syn=syn
            )
        df = utils.standardize_column_names(df=df)
        df = utils.standardize_values(df=df)
        raw_entities[entity_name] = df
        schemas[entity_name] = entity.get("schema", entity_name)

    # Input specs are written against source column names, so validation runs before
    # the dataset's column_rename. schema defaults to name so unique files need no
    # extra key; many-of-a-kind files share one spec via schema.
    validate.validate_inputs(raw_entities, schemas)

    entities_as_df = {}
    for entity_name, df in raw_entities.items():
        if "column_rename" in dataset_obj[dataset_name].keys():
            df = utils.rename_columns(
                data=df, column_map=dataset_obj[dataset_name]["column_rename"]
            )
        entities_as_df[entity_name] = df

    # get provenance if any
    provenance_ids = get_provenance_ids(dataset_obj, dataset_name, file_ids)

    if "custom_transformations" in dataset_obj[dataset_name].keys():
        transform_result = apply_custom_transformations(
            datasets=entities_as_df,
            dataset_name=dataset_name,
            dataset_obj=dataset_obj[dataset_name],
        )

    else:
        transform_result = entities_as_df[list(entities_as_df)[0]]

    if "agora_rename" in dataset_obj[dataset_name].keys():
        transform_result = utils.rename_columns(
            data=transform_result, column_map=dataset_obj[dataset_name]["agora_rename"]
        )

    output_path = _write_output(
        transform_result=transform_result,
        final_format=final_format,
        staging_path=staging_path,
        filename=dataset_name + "." + final_format,
        dataset_name=dataset_name,
    )

    gx_enabled = dataset_obj[dataset_name].get("gx_enabled", False) and not skip_gx
    gx_suite = dataset_obj[dataset_name].get("gx_suite", dataset_name)

    if gx_enabled:
        gx_runner = GreatExpectationsRunner(
            syn=syn,
            dataset_path=output_path,
            dataset_name=dataset_name,
            expectation_suite_name=gx_suite,
            staging_path=staging_path,
            upload_folder=gx_folder if upload else None,
            nested_columns=_get_gx_nested_columns(dataset_obj),
        )
        gx_runner.run()

        dataset_report.set_attributes(
            gx_report_file=gx_runner.report_file,
            gx_report_version=gx_runner.report_version,
            gx_report_link=DatasetReport.format_link(
                syn_id=gx_runner.report_file, version=gx_runner.report_version
            ),
            gx_failures=gx_runner.failures,
            gx_failure_message=gx_runner.failure_message,
            gx_warnings=gx_runner.warnings,
            gx_warning_message=gx_runner.warning_message,
        )

        if upload and not gx_runner.failures:
            file_id, file_version = load.load(
                file_path=output_path,
                provenance=provenance_ids,
                destination=dataset_obj[dataset_name]["destination"],
                syn=syn,
            )

            dataset_report.set_attributes(
                adt_output_file=file_id,
                adt_output_version=file_version,
                adt_output_link=DatasetReport.format_link(
                    syn_id=file_id, version=file_version
                ),
            )

    elif upload:
        load.load(
            file_path=output_path,
            provenance=provenance_ids,
            destination=dataset_obj[dataset_name]["destination"],
            syn=syn,
        )

    if dataset_obj[dataset_name].get("auto_delete_output"):
        if extract.delete_file(output_path):
            logger.info("Deleted staging output %s", output_path)

    return dataset_report if gx_enabled else None


def create_data_manifest(
    syn: synapseclient.Synapse, parent: Folder | str | None = None
) -> Union[DataFrame, None]:
    """Creates data manifest (dataframe) that has the IDs and version numbers of child synapse files

    Args:
        syn (synapseclient.Synapse): Synapse client session.
        parent (Folder/str, optional): synapse folder or synapse id pointing to parent synapse folder. Defaults to None.

    Returns:
        Dataframe containing IDs and version numbers of folders within the parent directory, or None if parent is None
    """

    if not parent:
        return None

    files = []

    if isinstance(parent, str):
        parent = Folder(id=parent).get(synapse_client=syn)

    for _, _, nondirs in parent.walk(recursive=False, synapse_client=syn):
        files.extend(nondirs)

    manifest_rows = [
        {
            "id": file.id,
            "version": (
                file.version_number + 1
                if file.name == DATA_MANIFEST_FILENAME
                or file.name == "dataversion.json"
                else file.version_number
            ),
        }
        for file in files
    ]

    return DataFrame(manifest_rows)


def upload_manifest_and_dataversion(
    syn: synapseclient.Synapse,
    manifest_path: str,
    manifest_df: DataFrame,
    destination: str,
    team_images_id: Optional[str],
    staging_path: str,
) -> tuple[str, int]:
    """Uploads the data manifest CSV and dataversion.json to Synapse.

    Args:
        syn (synapseclient.Synapse): Synapse client session.
        manifest_path (str): Local path to the manifest CSV file.
        manifest_df (DataFrame): DataFrame containing IDs and version numbers of files within the destination directory.
        destination (str): Synapse ID of the destination folder.
        team_images_id (str, optional): Synapse ID of the team_images folder. Passed to dataversion.json if provided.
        staging_path (str): Path to the local staging directory.

    Returns:
        tuple[str, int]: Synapse file ID and version number of the uploaded manifest.
    """
    file_id, file_version = load.load(
        file_path=manifest_path,
        provenance=manifest_df["id"].to_list(),
        destination=destination,
        syn=syn,
    )
    upload_dataversion_metadata(
        syn=syn,
        file_id=file_id,
        file_version=file_version,
        team_images_id=team_images_id,
        staging_path=staging_path,
        destination=destination,
    )
    return file_id, file_version


@log_time(func_name="process_all_files", logger=logger)
def process_all_files(
    syn: synapseclient.Synapse,
    config_path: str = None,
    platform: Platform = Platform.LOCAL,
    run_id: str = None,
    upload: bool = True,
    skip_manifest: bool = False,
    filter_datasets: Optional[List[str]] = None,
    skip_gx: bool = False,
):
    """This function will read through the entire configuration and process each file listed.

    Args:
        syn (synapseclient.Session): Synapse client session
        config_path (str, optional): path to configuration file. Defaults to None.
        platform (Platform, optional): Platform where the process is being run. One of LOCAL, GITHUB, NEXTFLOW. Defaults to LOCAL.
        run_id (str, optional): Unique identifier for the processing run. Defaults to None.
        upload (bool, optional): Whether or not to upload the data to Synapse. Defaults to True.
        skip_manifest (bool, optional): If True, skips uploading the data manifest and dataversion.json to Synapse. Defaults to False.
        filter_datasets (List[str], optional): List of dataset names to process. If None, all datasets in the config will be processed. Defaults to None.
        skip_gx (bool, optional): If True, skips GX validation for every dataset, regardless of `gx_enabled` in the config.
            Cannot be combined with `upload=True`, since GX is what keeps invalid data from being uploaded. Defaults to False.

    Raises:
        ValueError: If `skip_gx` and `upload` are both True.
    """
    if skip_gx and upload:
        raise ValueError(
            "GX validation cannot be skipped (--no-gx) when uploading to Synapse (--upload). "
            "Remove one of the two options."
        )
    if skip_gx:
        logger.info(
            "GX validation is disabled for this run (--no-gx); gx_enabled is ignored for all datasets."
        )

    if platform == Platform.LOCAL and upload is True:
        logger.warning(
            """Data will be uploaded to Synapse despite the platform being set to `LOCAL`.
            Make sure you have provided a configuration file with alternative upload `destination` and `gx_folder`.
            See the contributing guide for more information."""
        )

    config = utils._get_config(config_path=config_path)
    assert_no_unexpanded_folders(config)
    datasets = config["datasets"]
    destination = config["destination"]
    gx_table = config["gx_table"]

    staging_path = config.get("staging_path") or DEFAULT_STAGING_PATH
    load.create_temp_location(staging_path=staging_path)

    reporter = ADTGXReporter(
        syn=syn,
        platform=platform,
        run_id=run_id,
        table_id=gx_table,
        upload=upload,
    )
    if filter_datasets:
        # Each entry in datasets is a single-key dict where the key is the dataset name (e.g. {"gene_info": {...}}).
        # Keep only the datasets whose name appears in filter_datasets.
        datasets = [d for d in datasets if list(d.keys())[0] in filter_datasets]
        if not datasets:
            raise ValueError(
                f"No datasets found matching: {filter_datasets}. "
                "Check that the dataset names match those in the config. "
                "To specify multiple datasets, use a comma-separated list"
            )

    error_list = []
    for dataset in datasets:
        try:
            dataset_report = process_dataset(
                dataset_obj=dataset,
                staging_path=staging_path,
                gx_folder=config["gx_folder"],
                syn=syn,
                upload=upload,
                skip_gx=skip_gx,
            )
            if dataset_report:
                reporter.add_report(dataset_report)
                if dataset_report.gx_failures:
                    raise ADTDataValidationError(dataset_report.gx_failure_message)
        except Exception as e:
            import traceback

            error_message = (
                f"{list(dataset.keys())[0]}:\n {str(e)}\n{traceback.format_exc()}"
            )
            error_list.append(error_message)

    if error_list:
        reporter.update_table()

        raise ADTDataProcessingError(
            "\nData Processing has failed for one or more data sources. Refer to the list of errors below to address issues:\n"
            + "\n".join(error_list)
        )

    if upload and not skip_manifest:
        manifest_df = create_data_manifest(syn=syn, parent=destination)
        manifest_path = load.df_to_csv(
            df=manifest_df, staging_path=staging_path, filename=DATA_MANIFEST_FILENAME
        )
        file_id, file_version = upload_manifest_and_dataversion(
            syn=syn,
            manifest_path=manifest_path,
            manifest_df=manifest_df,
            destination=destination,
            team_images_id=config.get("team_images_id", None),
            staging_path=staging_path,
        )

        reporter.data_manifest_file = file_id
        reporter.data_manifest_version = file_version
        reporter.data_manifest_link = DatasetReport.format_link(
            syn_id=file_id, version=file_version
        )

    reporter.update_table()


app = Typer(add_completion=False)

input_path_arg = Argument(
    ..., help="Path to configuration file for processing run (Required)."
)

platform_opt = Option(
    "LOCAL",
    "--platform",
    "-p",
    help="Platform that is running the process. Must be one of LOCAL, GITHUB, or NEXTFLOW (Optional, defaults to LOCAL).",
    show_default=True,
)
run_id_opt = Option(
    None,
    "--run_id",
    "-r",
    help="Run ID of the process. This is used to identify the run in the GX table. (Optional)",
    show_default=True,
)
upload_opt = Option(
    False,
    "--upload",
    "-u",
    help="Boolean value that toggles whether or not files or GX reports will be uploaded to Synapse. The absence of this option means "
    "`False` - that neither output data files nor GX reports will be uploaded to Synapse. Setting "
    "`--upload` in the command will cause both to be uploaded. (Optional, defaults to False)",
    show_default=True,
)
synapse_auth_opt = Option(
    None,
    "--token",
    "-t",
    help="Synapse authentication token. (Required, Defaults to environment variable SYNAPSE_AUTH_TOKEN via syn.login() functionality "
    "https://python-docs.synapse.org/reference/client/?h=syn.login#synapseclient.Synapse.login)",
    show_default=False,
)
datasets_opt = Option(
    None,
    "--dataset",
    "-d",
    help="Name of a dataset to process. Can be specified multiple times or as a comma-separated list to process multiple datasets. "
    "If omitted, all datasets in the config are processed. (Optional, defaults to None)",
    show_default=True,
)
manifest_opt = Option(
    False,
    "--skip-manifest",
    "-s",
    help="Boolean flag that skips uploading the data manifest and dataversion.json to Synapse. "
    "The absence of this option means `False` - that both the data manifest and dataversion.json will be uploaded to Synapse when `--upload` is set. "
    "Setting `--skip-manifest` prevents both from being uploaded. (Optional, defaults to False)",
    show_default=True,
)
no_gx_opt = Option(
    False,
    "--no-gx",
    help="Boolean flag that skips Great Expectations validation for every dataset in this run, regardless of "
    "`gx_enabled` in the config. Useful for fast local test runs. Cannot be combined with `--upload`. "
    "(Optional, defaults to False)",
    show_default=True,
)


@app.command()
def process(
    config_path: str = input_path_arg,
    platform: str = platform_opt,
    run_id: str = run_id_opt,
    upload: bool = upload_opt,
    auth_token: str = synapse_auth_opt,
    dataset: list[str] | None = datasets_opt,
    skip_manifest: bool = manifest_opt,
    skip_gx: bool = no_gx_opt,
) -> None:
    """Process the configuration file and execute the data processing pipeline based on options.

    Args:
        config_path (str): Path to the configuration file for the processing run.
        platform (str): Platform that is running the process. Must be one of LOCAL, GITHUB, or NEXTFLOW.
        run_id (str): Run ID of the process. Used to identify the run in the GX table.
        upload (bool): Boolean value to toggle whether files will be uploaded to Synapse.
        auth_token (str): Synapse authentication token. Defaults to environment variable SYNAPSE_AUTH_TOKEN.
        dataset (list[str] | None): Name of a dataset to process. Can be specified multiple times or as a
            comma-separated list to process multiple datasets.
            If omitted, all datasets in the config are processed. (Optional, defaults to None)
        skip_manifest (bool): If True, skips uploading the data manifest and dataversion.json to Synapse.
            (Optional, defaults to False)
        skip_gx (bool): If True, skips GX validation for every dataset. Cannot be combined with `--upload`.
            (Optional, defaults to False)
    """
    syn = utils._login_to_synapse(token=auth_token)
    platform_enum = Platform(platform)

    filter_datasets = (
        [name.strip() for entry in dataset for name in entry.split(",")]
        if dataset
        else None
    )
    process_all_files(
        syn=syn,
        config_path=config_path,
        platform=platform_enum,
        run_id=run_id,
        upload=upload,
        filter_datasets=filter_datasets,
        skip_manifest=skip_manifest,
        skip_gx=skip_gx,
    )


@app.command()
def release(
    config_path: str = input_path_arg,
    auth_token: str = synapse_auth_opt,
) -> None:
    """Create a data release without processing any datasets. Generates and uploads a data manifest and dataversion.json for the target Synapse destination folder.

    Args:
        config_path (str): Path to the configuration file for the processing run.
        auth_token (str): Synapse authentication token. Defaults to environment variable SYNAPSE_AUTH_TOKEN.
    """
    syn = utils._login_to_synapse(token=auth_token)
    config = utils._get_config(config_path=config_path)
    destination = config["destination"]
    staging_path = config.get("staging_path") or DEFAULT_STAGING_PATH
    load.create_temp_location(staging_path=staging_path)

    manifest_df = create_data_manifest(syn=syn, parent=destination)
    manifest_path = load.df_to_csv(
        df=manifest_df, staging_path=staging_path, filename=DATA_MANIFEST_FILENAME
    )
    file_id, file_version = upload_manifest_and_dataversion(
        syn=syn,
        manifest_path=manifest_path,
        manifest_df=manifest_df,
        destination=destination,
        team_images_id=config.get("team_images_id", None),
        staging_path=staging_path,
    )
    logger.info(
        "Data manifest uploaded to Synapse: file_id=%s, file_version=%s",
        file_id,
        file_version,
    )


validate_file_arg = Argument(
    ...,
    exists=True,
    dir_okay=False,
    help="Path to an existing processed data file to validate, e.g. staging/gene_info.json (Required).",
)
suite_opt = Option(
    None,
    "--suite",
    help="Name of the GX expectation suite to validate against. (Optional, defaults to the dataset's `gx_suite` "
    "when --config is given and the dataset's config has `gx_suite`, otherwise to the file name without its "
    "extension, which is the dataset name for files written by `adt process`.)",
    show_default=False,
)
validate_config_opt = Option(
    None,
    "--config",
    "-c",
    help="Path to the configuration file that produces this dataset. Used to look up the dataset's "
    "`gx_nested_columns`, `gx_suite` and `staging_path`. The file name without its extension must match the "
    "dataset's name in the config. Required for suites that validate nested columns. (Optional)",
    show_default=False,
)

# Named validate_file so it doesn't shadow the `validate` module imported from agoradatatools.etl.
@app.command(name="validate")
def validate_file(
    file_path: Path = validate_file_arg,
    suite: str | None = suite_opt,
    config_path: str | None = validate_config_opt,
) -> None:
    """Run a Great Expectations suite on an existing local file. Nothing is uploaded to Synapse.

    Raises ADTDataValidationError (exit code 1) if any expectation fails. Warnings alone don't raise.

    Args:
        file_path (Path): Path to the processed data file to validate.
        suite (str | None): Name of the GX expectation suite. Defaults to the dataset's `gx_suite` when
            `config_path` is given and the dataset's config has `gx_suite`, otherwise to the file name
            without its extension.
        config_path (str | None): Path to the configuration file, used to look up `gx_nested_columns`,
            `gx_suite` and `staging_path` for the dataset named like the file.
    """
    dataset_name = file_path.stem
    suite_name = suite or dataset_name
    nested_columns = None
    staging_path = DEFAULT_STAGING_PATH
    if config_path:
        config = utils._get_config(config_path=config_path)
        try:
            dataset_obj = _find_dataset(config=config, dataset_name=dataset_name)
        except ValueError as e:
            raise BadParameter(
                f"{e} Check that --config is the config that produces this file, or ensure the file's name "
                "matches its dataset name.",
                param_hint="--config",
            )
        nested_columns = _get_gx_nested_columns(dataset_obj)
        if not suite:
            suite_name = dataset_obj[dataset_name].get("gx_suite", dataset_name)
        staging_path = config.get("staging_path") or staging_path

    gx_runner = GreatExpectationsRunner(
        syn=None,
        dataset_path=str(file_path),
        dataset_name=dataset_name,
        staging_path=staging_path,
        upload_folder=None,
        nested_columns=nested_columns,
        expectation_suite_name=suite_name,
    )
    if not gx_runner.check_if_expectation_suite_exists():
        available = ", ".join(sorted(gx_runner.context.list_expectation_suite_names()))
        raise BadParameter(
            f"No expectation suite named '{suite_name}'. Pass --suite with one of: {available}",
            param_hint="--suite",
        )

    gx_runner.run()

    if gx_runner.warning_message:
        logger.warning(gx_runner.warning_message)

    if gx_runner.failures:
        if not config_path:
            logger.info(
                "No --config was given, so no nested columns were converted to JSON. If this suite validates "
                "nested columns, rerun with --config."
            )
        raise ADTDataValidationError(gx_runner.failure_message)
    logger.info(f"{file_path} passed the '{suite_name}' expectation suite.")


expand_input_opt = Option(
    ...,
    "--input",
    "-i",
    help="Path to the expand config (an ordinary ADT config that may contain a folders key).",
)
expand_output_opt = Option(
    ...,
    "--output",
    "-o",
    help="Path to write the expanded config. Written only if expansion succeeds.",
)


@app.command()
def expand(
    input_path: str = expand_input_opt,
    output_path: str = expand_output_opt,
    auth_token: str = synapse_auth_opt,
) -> None:
    """Expand folders keys in a config into one dataset per matching Synapse file.

    Args:
        input_path: Path to the expand config.
        output_path: Path to write the expanded config.
        auth_token: Synapse authentication token. Defaults to environment variable
            SYNAPSE_AUTH_TOKEN.
    """
    syn = utils._login_to_synapse(token=auth_token)
    expand_and_write(input_path=input_path, output_path=output_path, syn=syn)


if __name__ == "__main__":
    app()
