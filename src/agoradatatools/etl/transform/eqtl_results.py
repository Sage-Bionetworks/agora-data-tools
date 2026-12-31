"""Transform one eQTL results file into the eqtl_results collection."""

import logging
from typing import Any

import numpy as np
import pandas as pd

from agoradatatools.etl.validation_utils import validate_references_exist

logger = logging.getLogger(__name__)

# Offset for _signed_log_sort_key. Must be smaller than every nonzero beta and maf,
# because values at or below it all get a sort key of 0.
SORT_KEY_EPSILON = 1e-300

OUTPUT_COLUMNS = [
    "variant",
    "variant_location",
    "effect_direction",
    "gene_symbol",
    "ensembl_gene_id",
    "gene_location",
    "beta",
    "beta_numeric",
    "assoc_p_val",
    "assoc_p_val_numeric",
    "maf",
    "maf_numeric",
    "minor_allele",
    "reference_allele",
    "cell_type_id",
    "cell_class",
    "cell_class_short",
    "cell_subclass",
    "cell_subclass_short",
]


def _location(
    chromosome: pd.Series, start: pd.Series, end: pd.Series
) -> list[dict[str, Any]]:
    """Build a {chr, start, end} object per row.

    chr is cast to string because the results file's chr parses as an integer
    and the gene map's chromosome_name mixes integers with X and MT.
    """
    return [
        {"chr": str(chrom), "start": int(start_pos), "end": int(end_pos)}
        for chrom, start_pos, end_pos in zip(chromosome, start, end)
    ]


def _effect_direction(beta: pd.Series) -> pd.Series:
    """Map beta sign to Up, Down, or the string None, per EX-231."""
    return pd.Series(
        np.where(beta > 0, "Up", np.where(beta < 0, "Down", "None")),
        index=beta.index,
    )


def _signed_log_sort_key(values: pd.Series) -> pd.Series:
    """Offset signed-log sort key, per EX-231.

    sign(x) * (log10(|x|) - log10(epsilon)), or 0 when |x| <= epsilon. The offset
    keeps the log term positive so that applying the sign preserves the order of x.
    """
    magnitude = values.abs().clip(lower=SORT_KEY_EPSILON)
    return np.sign(values) * (np.log10(magnitude) - np.log10(SORT_KEY_EPSILON))


def transform_eqtl_results(
    datasets: dict[str, pd.DataFrame], cell_type_id: str
) -> pd.DataFrame:
    """Build one output row per variant-gene association.

    Drops compound rsIDs (values that contain a semicolon) and variants with no
    MAF. target_gene is matched to hgnc_symbol, then to ensembl_gene_id.
    gene_symbol is the map's hgnc_symbol. gene_location comes from the gene
    map; variant_location uses the results row with start and end both set to
    the results end. Alleles come from the results file: minor_allele is
    assessed_allele and reference_allele is non_assessed_allele.
    assoc_p_val_numeric is log10 of p_value. A p_value of 0 uses log10 of the
    smallest positive float so the sort value is finite and smaller than
    log10 of every positive p_value. beta_numeric and maf_numeric are offset
    signed-log sort keys, not the values themselves. Display fields beta,
    assoc_p_val and maf are str() of the parsed floats.

    cell_type_id may be a label map id or the cell type from a results filename.
    It is lowercased and underscores are removed before the lookup, so
    EN_L2_3_IT matches enl23it.
    """
    cell_type_id = cell_type_id.lower().replace("_", "")
    labels = datasets["eqtl_cell_label_map"]
    validate_references_exist(
        [cell_type_id],
        labels["cell_type_id"],
        source_name="cell_type_id",
        target_name="eqtl_cell_label_map",
        item_name="cell types",
    )
    label_row = labels.loc[labels["cell_type_id"] == cell_type_id].iloc[0]

    results = datasets["eqtl_results_file"].copy()
    results = results.loc[
        ~results["variant_id"].astype(str).str.contains(";", regex=False)
    ]

    maf = datasets["variant_maf"][["variant_id", "maf"]]
    missing_maf = ~results["variant_id"].isin(maf["variant_id"])
    logger.info(
        "Dropped %s variant(s) (%s row(s)) with no MAF",
        results.loc[missing_maf, "variant_id"].nunique(),
        int(missing_maf.sum()),
    )
    results = results.loc[~missing_maf].merge(
        maf, on="variant_id", how="inner", validate="m:1"
    )

    genes = datasets["ens_to_symbol_map"][
        [
            "ensembl_gene_id",
            "hgnc_symbol",
            "chromosome_name",
            "start_position",
            "end_position",
        ]
    ]
    on_symbol = results["target_gene"].isin(set(genes["hgnc_symbol"]))
    remaining = results.loc[~on_symbol]
    validate_references_exist(
        remaining["target_gene"],
        genes["ensembl_gene_id"],
        source_name="eqtl_results_file",
        target_name="ens_to_symbol_map",
        item_name="genes",
    )
    by_symbol = results.loc[on_symbol].merge(
        genes,
        left_on="target_gene",
        right_on="hgnc_symbol",
        how="inner",
        validate="m:1",
    )
    by_ensembl = remaining.merge(
        genes,
        left_on="target_gene",
        right_on="ensembl_gene_id",
        how="inner",
        validate="m:1",
    )
    results = pd.concat([by_symbol, by_ensembl], ignore_index=True)

    beta = results["beta"].astype(float)
    p_value = results["p_value"].astype(float)
    maf_value = results["maf"].astype(float)
    p_for_log = p_value.mask(p_value == 0, np.nextafter(0.0, 1.0))

    results["variant"] = results["variant_id"]
    # Start and end are both the results end, matching chromosome_features.
    results["variant_location"] = _location(
        results["chr"], results["end"], results["end"]
    )
    results["effect_direction"] = _effect_direction(beta)
    results["gene_symbol"] = results["hgnc_symbol"]
    results["gene_location"] = _location(
        results["chromosome_name"],
        results["start_position"],
        results["end_position"],
    )
    results["beta_numeric"] = _signed_log_sort_key(beta)
    results["beta"] = beta.map(lambda value: str(float(value)))
    results["assoc_p_val_numeric"] = np.log10(p_for_log)
    results["assoc_p_val"] = p_value.map(lambda value: str(float(value)))
    results["maf_numeric"] = _signed_log_sort_key(maf_value)
    results["maf"] = maf_value.map(lambda value: str(float(value)))
    results["minor_allele"] = results["assessed_allele"]
    results["reference_allele"] = results["non_assessed_allele"]
    results["cell_type_id"] = label_row["cell_type_id"]
    results["cell_class"] = label_row["cell_class"]
    results["cell_class_short"] = label_row["cell_class_short"]
    results["cell_subclass"] = label_row["cell_subclass"]
    results["cell_subclass_short"] = label_row["cell_subclass_short"]

    return results[OUTPUT_COLUMNS].reset_index(drop=True)
