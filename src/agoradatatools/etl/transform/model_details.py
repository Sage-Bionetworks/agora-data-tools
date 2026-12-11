"""
This module contains the transformation logic for the model_details datasets.
This is for the Model AD project.
"""

from typing import Any

import pandas as pd

from agoradatatools.etl.transform.immunohisto_transform import immunohisto_transform
from agoradatatools.etl.utils import (
    check_column_rules,
    check_required_datasets_and_columns,
    normalize_null_values,
    delim_string_to_list,
    validate_references_exist,
)
from agoradatatools.etl.transform.transform_utils.model_ad_transform_utils import (
    GENETIC_MODIFICATIONS_COLUMN_RULES,
    GENETIC_MODIFICATIONS_REQUIRED_COLUMNS,
    MODEL_METADATA_REQUIRED_COLUMNS,
    build_expression_results_url,
    process_genetic_modifications,
    zero_pad_jax_ids,
)
from agoradatatools.etl.transform.transform_utils.model_ad_expression_utils import (
    build_model_to_model_group_lookup,
    determine_result_order,
    prepare_genotype_label_map,
)

REQUIRED_INPUT = {
    "model_genetic_modifications": GENETIC_MODIFICATIONS_REQUIRED_COLUMNS,
    "model_metadata": MODEL_METADATA_REQUIRED_COLUMNS,
    "immunohisto_measure_order": [
        "dataset_name",
        "evidence_type",
    ],
    "genotype_label_map": [
        "model",
        "model_group",
        "display_label",
        "result_order",
    ],
    "biomarkers": [
        "name",
        "evidence_type",
        "value",
        "units",
        "age",
        "tissue",
        "sex",
        "genotype",
        "individual_id",
    ],
    "pathology": [
        "name",
        "evidence_type",
        "value",
        "units",
        "age",
        "tissue",
        "sex",
        "genotype",
        "individual_id",
    ],
}

COLUMN_RULES = {
    "model_genetic_modifications": GENETIC_MODIFICATIONS_COLUMN_RULES,
}


def add_result_order(entries: list[dict[str, Any]], result_order: list[str]) -> None:
    """
    Add 'result_order' to each entry, placing it before 'data' so metadata is easy
    to scan without scrolling past a potentially large 'data' list.

    Args:
        entries (list[dict[str, Any]]): Biomarker and/or pathology entries (as produced
            by immunohisto_transform) to annotate with result_order. Each entry is
            assumed to already have a 'data' key.
        result_order (list[str]): The ordered display labels to attach to every entry.

    Returns:
        None - the dictionaries are mutated in place.

    Raises:
        KeyError: If an entry does not already have a 'data' key.
    """
    for entry in entries:
        data = entry.pop("data")
        entry["result_order"] = result_order
        entry["data"] = data


def transform_model_details(
    datasets: dict[str, pd.DataFrame],
    required_input: dict[str, list[str]] = REQUIRED_INPUT,
) -> list[dict[str, Any]]:
    """
    Transforms the model_details souce files into a structured format for Model AD.

    Source Files: model_metadata (syn76069176), model_genetic_modifications (syn76147521),
    pathology (syn61357279), biomarkers (syn61250724), genotype_label_map (syn69014401)

    Expected Transformations:
        1. Column renames are applied to Pathology and Biomarkers:
            - measure -> evidence_type
            - ageDeath -> age
            - measurement -> value
        2. Sex and tissue values are converted to use Initial Caps (e.g. Female, Cerebral Cortex)
        3. Biomarker measure (pre-transform in source file) aka evidence_type (post-transform
        in output file)values use &beta; entity codes, instead of beta string literals
        4. Human Ensembl IDs and gene symbols are used in place of mouse values for human transgenes
        5. Each model's biomarkers and pathology entries are annotated with the 'result_order' from genotype_label_map.
           Raise an error if there is no matching model or genotype.

    Args:
        datasets (dict[str, pd.DataFrame]): Dictionary of dataset names mapped to their DataFrame.
        required_input (dict[str, list[str]]): Dictionary of required input datasets and columns.

    Returns:
        list[dict[str, Any]]: A list containing dictionaries with the transformed data.

    Raises:
        ValueError: If required datasets are missing, if required columns are missing from any
            dataset, if a genotype in a model's biomarkers/pathology data has no matching row in
            the label map for that model, or if a model has biomarkers/pathology entries but no
            rows in the label map at all.
    """
    # Undo the column rename for genotype_label_map to preserve the 'model' column.
    if "genotype_label_map" in datasets:
        datasets["genotype_label_map"] = datasets["genotype_label_map"].rename(
            columns={"name": "model"}
        )

    check_required_datasets_and_columns(datasets, required_input)
    check_column_rules(datasets, COLUMN_RULES)

    # Load and prepare datasets
    model_metadata_df = datasets["model_metadata"]
    model_genetic_modifications_df = process_genetic_modifications(
        datasets["model_genetic_modifications"]
    )

    model_metadata_df = normalize_null_values(
        model_metadata_df,
        boolean_columns=["transcriptomics", "proteomics", "disease_correlation"],
        empty_string_columns=["rrid", "alzforum_id"],
    )

    # Ensure jax_id preserves leading zeros by converting to string with proper formatting
    model_metadata_df["jax_id"] = zero_pad_jax_ids(model_metadata_df["jax_id"])

    # Prepare biomarker and pathology dataframes
    grouped_biomarkers = immunohisto_transform(datasets, dataset_name="biomarkers")
    grouped_pathology = immunohisto_transform(datasets, dataset_name="pathology")

    # Map each model to its model_group's ordered display labels (every label in the
    # group), for the result_order.
    genotype_label_map_df = prepare_genotype_label_map(datasets["genotype_label_map"])

    # Normalize display labels by removing " (UCI)" suffix, if it exists in the label.
    genotype_label_map_df["display_label"] = genotype_label_map_df[
        "display_label"
    ].str.replace(" (UCI)", "")
    model_to_group = build_model_to_model_group_lookup(genotype_label_map_df)
    order_by_group = {
        model_group: determine_result_order(group_df)
        for model_group, group_df in genotype_label_map_df.groupby("model_group")
    }
    result_order_by_model = {
        model: order_by_group[model_group]
        for model, model_group in model_to_group.items()
    }

    # Convert matching controls and aliases from comma-delimited strings to lists
    for col_name in ["matched_controls", "aliases"]:
        model_metadata_df[col_name] = model_metadata_df[col_name].apply(
            delim_string_to_list, delim=","
        )

    # Process each model
    result = []
    for _, model_row in model_metadata_df.iterrows():
        model_name = model_row["name"]

        # Get genetic info for this model
        genetic_info = (
            model_genetic_modifications_df[
                model_genetic_modifications_df["name"] == model_name
            ]
            .drop(columns=["name"])
            .to_dict(orient="records")
        )

        # Process the biomarkers and pathology datasets for this model
        model_biomarkers = [x for x in grouped_biomarkers if x["name"] == model_name]
        model_pathology = [x for x in grouped_pathology if x["name"] == model_name]

        # Check that all referenced genotypes for the model's biomarkers/pathology entries
        # exist in the genotype label map (covering data shared across models in the same
        # group), then add result_order onto every biomarkers/pathology entry. Raise an
        # error if any genotypes are missing in the map or if result_order would be empty.
        genotypes_to_check = {
            record["genotype"]
            for entry in model_biomarkers + model_pathology
            for record in entry["data"]
            if pd.notna(record["genotype"]) and record["genotype"] != ""
        }
        genotypes_in_label_map = set(
            genotype_label_map_df.loc[
                genotype_label_map_df["model_group"]
                == model_to_group.get(model_name, model_name),
                "display_label",
            ]
        )
        validate_references_exist(
            genotypes_to_check,
            genotypes_in_label_map,
            source_name=f"biomarkers/pathology for model '{model_name}'",
            target_name="genotype_label_map",
            item_name="genotypes",
        )
        result_order = result_order_by_model.get(model_name) or order_by_group.get(
            model_name, []
        )
        if not result_order and (model_biomarkers or model_pathology):
            raise ValueError(
                f"Model '{model_name}' has biomarkers/pathology entries but no rows in "
                "genotype_label_map, so result_order would be empty."
            )
        add_result_order(model_biomarkers + model_pathology, result_order)

        # Build the complete model entry
        model_entry = {
            "name": model_name,
            "matched_controls": model_row["matched_controls"],
            "model_type": model_row["model_type"],
            "contributing_group": model_row["contributing_group"],
            "study_synid": model_row["study_synid"],
            "rrid": model_row["rrid"],
            "jax_id": model_row["jax_id"],
            "alzforum_id": model_row["alzforum_id"],
            "genotype": model_row["genotype"],
            "aliases": model_row["aliases"],
            "transcriptomics": None,
            "proteomics": None,
            "disease_correlation": None,
            "spatial_transcriptomics": None,
            "genetic_info": genetic_info,
            "biomarkers": model_biomarkers,
            "pathology": model_pathology,
        }

        # Add transcriptomics, proteomics, and disease correlation links if they exist
        model_entry["transcriptomics"] = build_expression_results_url(
            model_row, result_type="transcriptomics"
        )
        model_entry["proteomics"] = build_expression_results_url(
            model_row, result_type="proteomics"
        )
        model_entry["disease_correlation"] = (
            f"comparison/correlation?models={model_name}"
            if bool(model_row["disease_correlation"])
            else None
        )

        result.append(model_entry)

    return result
