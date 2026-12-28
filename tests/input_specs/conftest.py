"""Shared fixtures for the input spec tests."""

import pandas as pd
import pytest


@pytest.fixture
def valid_frames() -> dict[str, pd.DataFrame]:
    """A well-formed example frame for every input spec, keyed by spec name.

    Built fresh for each test, so tests can edit the frames safely.
    """
    return {
        # ensembl_id may be null.
        "biodom_genes_mm": pd.DataFrame(
            {
                "biodomain": ["Apoptosis"],
                "abbr": ["Apo"],
                "label": ["Apoptosis"],
                "color": ["#000000"],
                "go_id": ["GO:0006915"],
                "goterm_name": ["apoptotic process"],
                "n_symbol": [1],
                "symbol": ["Gnai3"],
                "ensembl_id": [None],
            }
        ),
        "biomarkers": pd.DataFrame(
            {
                "model": ["5xFAD"],
                "type": ["Plasma Biomarkers"],
                "measurement": [1.5],
                "units": ["pg/mL"],
                "age_death": [4],
                "tissue": ["Plasma"],
                "sex": ["female"],
                "genotype": ["5xFAD_carrier"],
                "individual_id": ["12345"],
            }
        ),
        "disease_correlation_results": pd.DataFrame(
            {
                "cluster": ["Consensus Cluster A"],
                "module": ["TCXblue"],
                "mouse_model": ["5xFAD"],
                "sex": ["female"],
                "age": ["4 months"],
                "correlation": [0.42],
                "adjusted_p_value": [0.001],
            }
        ),
        "genotype_label_map": pd.DataFrame(
            {
                "model": ["3xTg-AD"],
                "model_group": ["3xTg-AD"],
                "display_label": ["3xTg-AD"],
                "genotype": ["3xTg-AD_carrier"],
                "result_order": [2],
                "model_type": ["Familial AD"],
            }
        ),
        # As emitted by read_yaml_into_df.
        "immunohisto_measure_order": pd.DataFrame(
            {
                "key": ["pathology"],
                "items": ["Plaque Density"],
            }
        ),
        "load2_harmonized_metadata": pd.DataFrame(
            {
                "individualid": ["12345"],
                "sex": ["female"],
                "agedeath": ["12 months"],
                "genotype": ["LOAD2_carrier"],
                "tissue": ["hippocampus"],
            }
        ),
        # units may be blank.
        "marmo_biomarker_measure_info": pd.DataFrame(
            {
                "result_column": ["ab42_ab40_ratio"],
                "evidence_type": ["A-beta 42/40 ratio"],
                "units": [""],
                "display_order": [3],
            }
        ),
        # collectionageunits may be blank. The transform interprets empty units.
        "marmo_biomaterial_metadata": pd.DataFrame(
            {
                "biomaterialid": ["BM001", "BM002"],
                "collectionage": [18, 24],
                "collectionageunits": ["months", ""],
            }
        ),
        "marmo_genotype_label_map": pd.DataFrame(
            {
                "model": ["PSEN1-M146V"],
                "genotype": ["PSEN1-M146V_carrier"],
                "display_label": ["PSEN1-M146V"],
                "result_order": [1],
            }
        ),
        "marmo_individual_metadata": pd.DataFrame(
            {
                "individualid": ["IND001"],
                "genotype": ["PSEN1-M146V_carrier"],
                "sex": ["female"],
            }
        ),
        "marmo_model_metadata": pd.DataFrame(
            {
                "model": ["PSEN1-M146V"],
                "model_type": ["Familial AD"],
                "study_synid": ["syn12345678"],
                "modified_gene": ["PSEN1"],
                "ensembl_gene_id": ["ENSCJAG00000000001"],
                "allele_type": ["Point mutation"],
            }
        ),
        # QC flags only have to be present. The transform interprets blank values.
        "marmo_results": pd.DataFrame(
            {
                "biomaterialid": ["BM001"],
                "individualid": ["IND001"],
                "qc_ab": ["pass"],
                "qc_neuro": [""],
            }
        ),
        "model_genetic_modifications": pd.DataFrame(
            {
                "model": ["3xTg-AD"],
                "mouse_gene_symbol": ["App"],
                "mouse_ensembl_id": ["ENSMUSG00000022892"],
                "allele": ["Allele1"],
                "allele_type": ["Transgenic"],
                "mgi_allele_id": ["2672831"],
                "human_gene_symbol": ["APP"],
                "human_ensembl_id": ["ENSG00000142192"],
            }
        ),
        "model_metadata": pd.DataFrame(
            {
                "model": ["3xTg-AD"],
                "matched_controls": ["B6129"],
                "model_type": ["Familial AD"],
                "contributing_group": ["UCI"],
                "study_synid": ["syn22964685"],
                "rrid": ["MMRRC_034830-JAX"],
                "jax_id": ["004807"],
                "alzforum_id": ["3xtg"],
                "genotype": ["B6;129-Tg"],
                "aliases": ["3xTg"],
                "transcriptomics": [True],
                "transcriptomics_url_categories_value": ["RNA"],
                "transcriptomics_url_models_value": [""],
                "disease_correlation": [False],
                "pathology": [True],
                "biomarkers": [True],
                "proteomics": [False],
                "proteomics_url_categories_value": [""],
                "proteomics_url_models_value": [""],
            }
        ),
        "mouse_gene_metadata": pd.DataFrame(
            {
                "ensembl_gene_id": ["ENSMUSG00000000001"],
                "gene_symbol": ["Gnai3"],
                "alias": ["Gnai-3"],
            }
        ),
        "pathology": pd.DataFrame(
            {
                "model": ["5xFAD"],
                "type": ["Plaque Density"],
                "measurement": [12.3],
                "units": ["percent"],
                "age_death": [4],
                "tissue": ["Cortex"],
                "sex": ["male"],
                "genotype": ["5xFAD_carrier"],
                "individual_id": ["12345"],
            }
        ),
        "protein_de_file": pd.DataFrame(
            {
                "protein_id": ["Gnai3|P27144"],
                "diff": [0.5],
                "padj": [0.01],
            }
        ),
        # Wide file: individualid plus one abundance column per protein.
        "protein_ne_file": pd.DataFrame(
            {
                "individualid": ["12345"],
                "Gnai3|P27144": [10.2],
            }
        ),
        "rna_de_file": pd.DataFrame(
            {
                "ensembl_gene_id": ["ENSMUSG00000000001"],
                "log2foldchange": [0.5],
                "padj": [0.01],
                "model": ["5xFAD"],
                "case": ["5xFAD_carrier"],
                "control": ["5xFAD_noncarrier"],
                "age": ["4 months"],
                "sex": ["female"],
                "tissue": ["hippocampus"],
            }
        ),
        "rna_ne_file": pd.DataFrame(
            {
                "ensembl_gene_id": ["ENSMUSG00000000001"],
                "expression": [12.5],
                "model": ["5xFAD"],
                "genotype": ["5xFAD_carrier"],
                "age": ["4 months"],
                "sex": ["female"],
                "tissue": ["hippocampus"],
                "individualid": ["12345"],
            }
        ),
        "uniprot_ensembl_map": pd.DataFrame(
            {
                "uniprot_id": ["P00001"],
                "ensembl_gene_id": ["ENSMUSG00000000001"],
            }
        ),
    }
