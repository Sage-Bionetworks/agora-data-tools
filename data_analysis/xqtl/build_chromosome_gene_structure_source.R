# This script builds the `chromosome_features` and `gene_structure` JSON source
# files for the xQTL explorer, using information from the eQTL results files and
# Ensembl release 104.
#
# Steps:
#   1. Download Ensembl 104 GTF and database files
#   2. Download all eQTL subclass-level results files from Synapse
#      - Extract all unique variants and their locations from these files
#   3. Read and clean up Ensembl source data
#      - Map each gene to a single canonical transcript
#      - Subset the GTF data to genes, plus transcript-level items (TES/TSS,
#        exons, UTRs) from canonical transcripts only
#   4. Create the `chromosome_features` file (all genes with variant data, plus
#      variant coordinates)
#      - Stack gene locations and variant locations into one data frame
#      - Create the nested `location` object for each item and write to JSON
#   5. Create the `gene_structure` file
#      5a. Further subset the GTF to only genes/transcript items that are
#          associated with a variant
#      5b. Extract transcription start site / transcription end site data
#          - TES/TSS label applied to start/end coordinates based on strand
#      5c. Extract exons
#      5d. Extract UTR data
#          - 5'/3' label applied based on strand
#      5e. Stack TSS/TES, exon, UTR, and variant data together
#          - Create the nested `item` object for each row
#          - Group all items together by gene and write to JSON
#
# JSON file structure for chromosome_features:
#   # Gene item
#   {
#     "type": "gene",
#     "ensembl_gene_id": "ENSG00000000419",
#     "gene_symbol": "DPM1",
#     "strand": "negative", # "positive" or "negative"
#     "location": { "chromosome": "20", "start": 50934867, "end": 50959140 }
#   }
#   # Variant item
#   {
#     "type": "variant",
#     "variant_id": "rs112618790",
#     "location": { "chromosome": "1", "start": 841852, "end": 841852 }
#   }
#
# JSON file structure for gene_structure:
# {
#   "gene_symbol": "DPM1",
#   "ensembl_gene_id": "ENSG00000000419",
#   "strand": "negative", # "positive" or "negative"
#   "items": [
#     { "type": "transcription-start-site", "start": 50958532, "end": 50958532 },
#     { "type": "transcription-end-site", "start": 50934870, "end": 50934870 },
#     { "type": "utr", "utr_type": "5'", "start": 50934870, "end": 50935131 },
#     { "type": "utr", "utr_type": "3'", "start": 50958524, "end": 50958532 },
#     { "type": "exon", "start": 50958363, "end": 50958532 },
#     ... # Any number of exons
#     { "type": "variant", "variant_id": "rs75765064", "start": 50895417, "end": 50895417 },
#     ... # Any number of variants
#   ]
# }

# Assumes the working directory is the main agora-data-tools folder
source(file.path("data_analysis", "setup_synapser.R"))
setup_synapser()

if (!require("tidyverse", quietly = TRUE)) {
  install.packages("tidyverse")
}
if (!require("BiocManager", quietly = TRUE)) {
  install.packages("BiocManager")
}
if (!require("rtracklayer", quietly = TRUE)) {
  BiocManager::install("rtracklayer")
}

library(rtracklayer)
library(dplyr)
library(stringr)
library(synapser)
library(jsonlite)
library(yaml)

# Set to FALSE to disable upload to source file directory
UPLOAD_TO_SYNAPSE <- TRUE

# xQTL Explorer Source Data folder
UPLOAD_SYNID <- "syn75312280"

# GitHub link to this script for provenance
github_url <- paste0(
  "https://github.com/Sage-Bionetworks/agora-data-tools/blob/dev/data_analysis",
  "/xqtl/build_chromosome_gene_structure_source.R"
)

# Assumes working directory is the main agora-data-tools folder
dir_input <- file.path("data_analysis", "xqtl", "input")
dir_output <- file.path("data_analysis", "xqtl", "output")

# Make directories if they don't exist
dir.create(dir_input, recursive = TRUE, showWarnings = FALSE)
dir.create(dir_output, recursive = TRUE, showWarnings = FALSE)


# 1. Download Ensembl source files ---------------------------------------------

# Ensembl 104 archive

# GTF file used for alignment
gtf_url <- "https://ftp.ensembl.org/pub/release-104/gtf/homo_sapiens/Homo_sapiens.GRCh38.104.gtf.gz"
gtf_file <- file.path(dir_input, basename(gtf_url))

# List of genes and their canonical transcripts
gene_info_url <- "https://ftp.ensembl.org/pub/release-104/mysql/homo_sapiens_core_104_38/gene.txt.gz"
gene_info_file <- file.path(dir_input, basename(gene_info_url))

# List of transcripts, used to translate numeric transcript IDs from the
# gene_info_file to the Ensembl transcript ID
transcript_info_url <- "https://ftp.ensembl.org/pub/release-104/mysql/homo_sapiens_core_104_38/transcript.txt.gz"
transcript_info_file <- file.path(dir_input, basename(transcript_info_url))

# Ensembl ID -> gene symbol map file on Synapse
# Assumes working directory is main agora-data-tools folder
cfg <- read_yaml(file.path("configs", "xqtl_prod.yaml"), eval.expr = TRUE)
id_map_entry <- which(sapply(cfg$files, "[[", "name") == "ens_to_symbol_map")
id_map_synid <- cfg$files[[id_map_entry]]$id

if (!file.exists(gtf_file)) {
  download.file(gtf_url, gtf_file, method = "curl")
}

if (!file.exists(gene_info_file)) {
  download.file(gene_info_url, gene_info_file, method = "curl")
}

if (!file.exists(transcript_info_file)) {
  download.file(transcript_info_url, transcript_info_file, method = "curl")
}

# Custom gene symbol -> Ensembl ID map file
synLogin(silent = TRUE)
id_map_file <- synGet(id_map_synid, downloadLocation = dir_input)$path


# 2. Download eQTL subclass results files --------------------------------------

# Get info about the files in the results folder
all_files <- synGetChildren("syn78770548", includeTypes = list("file"))$asList()
ids <- sapply(all_files, "[[", "id")

# This will take several minutes: there are ~500 files to download. Each file
# has different subsets of all possible variants, so we need to read every file
# to get the full set of variants for each chromosome.
results_files <- lapply(ids, synGet, downloadLocation = dir_input)
file_paths <- sapply(results_files, "[[", "path")

chromosomes <- str_extract(file_paths, "chr[0-9]+") |> unique() |> sort()

# To reduce memory usage, we read the files for one chromosome at a time and
# subset to unique values before moving to the next chromosome
variants <- lapply(chromosomes, function(chrom) {
  print(str_glue("Extracting variants for {chrom}"))

  chrom_files <- file_paths[grepl(str_glue("_{chrom}_"), file_paths)]
  chr_data <- lapply(chrom_files, function(file) {
    # Files are gzipped tsv files. Some columns need to be renamed.
    data <- read.table(gzfile(file), sep = "\t", header = TRUE) |>
      select(chr, start, end, variant_id, target_gene) |>
      dplyr::rename(chromosome = chr, gene_symbol = target_gene)
    return(data)
  })

  chr_data <- do.call(rbind, chr_data) |> distinct()
  print(str_glue(
    "...{length(unique(chr_data$variant_id))} unique variants found."
  ))

  return(chr_data)
})

variants <- do.call(rbind, variants) |>
  mutate(
    chromosome = as.character(chromosome),
    type = "variant",
    # Add +1 to each start coordinate to convert from 0-based to 1-based coords.
    # "end" is already (start + 1) and doesn't need adjustment.
    start = start + 1
  )


# 3. Read Ensembl source files -------------------------------------------------

# The GTF file doesn't contain information about which transcripts are the
# canonical transcript for each gene, so we join data from the Ensembl database.
# Need to read these files in with fread() because read.table can't handle mySQL
# encoding in the file.
gene_info <- data.table::fread(gene_info_file) |>
  as.data.frame() |>
  dplyr::rename(internal_transcript_id = V12,
                gene_id = V13)

transcript_info <- data.table::fread(transcript_info_file) |>
  as.data.frame() |>
  dplyr::rename(internal_transcript_id = V1,
                transcript_id = V14)

canonical_transcripts <- merge(gene_info, transcript_info,
                               by = "internal_transcript_id") |>
  select(gene_id, transcript_id)

# Check: There should be 1 canonical transcript per gene, and no duplicates
# across genes
stopifnot(nrow(distinct(canonical_transcripts)) == nrow(canonical_transcripts))
stopifnot(!duplicated(canonical_transcripts$gene_id))
stopifnot(!duplicated(canonical_transcripts$transcript_id))

# Custom Ensembl ID -> gene symbol map ensures unique gene symbols
ens_id_map <- read.csv(id_map_file) |>
  dplyr::rename(gene_symbol = hgnc_symbol) |>
  select(ensembl_gene_id, gene_symbol)

# GTF for Ensembl release 104
gtf <- rtracklayer::import(gtf_file, format = "gtf") |>
  # Subset to genes, or transcript-related items from canonical transcripts only
  subset(type == "gene" |
    transcript_id %in% canonical_transcripts$transcript_id)

# Rename some fields
gtf$ensembl_gene_id <- gtf$gene_id
gtf$chromosome <- as.character(seqnames(gtf))

# Pull in symbols from the symbol map to ensure uniqueness
gtf$gene_symbol <- dplyr::recode_values(
  gtf$gene_id,
  from = ens_id_map$ensembl_gene_id,
  to = ens_id_map$gene_symbol
)

# Check: all gene symbols should be unique
stopifnot(
  length(unique(gtf$ensembl_gene_id)) == length(unique(gtf$gene_symbol))
)

# Check: all genes we care about should be in canonical_transcripts
stopifnot(gtf$ensembl_gene_id %in% canonical_transcripts$gene_id)

# Check: all gene symbols in "variants" should exist in the GTF
stopifnot(unique(variants$gene_symbol) %in% unique(gtf$gene_symbol))

gtf_cols <- c(
  "chromosome", "ensembl_gene_id", "gene_symbol", "strand", "start", "end"
)


# 4. Chromosome features JSON --------------------------------------------------

# Gene locations -- only for genes that have variant data
genes_df <- subset(gtf, type == "gene") |>
  subset(gene_symbol %in% variants$gene_symbol) |>
  as.data.frame() |>
  select(all_of(gtf_cols), type) |>
  mutate(strand = ifelse(strand == "+", "positive", "negative"))

# Unique variants, ignoring potential duplicates associated with multiple genes
var_df <- variants |>
  select(-gene_symbol) |>
  distinct()

# Concatenate genes and variants -- list_rbind will add all columns from both
# data frames and fill with NA where needed. When a row has an NA value for a
# given column, write_json will skip that column when writing the entry, so
# only the information defined for each gene/variant ends up in the JSON.
chr_final <- purrr::list_rbind(list(genes_df, var_df))

# Creating a "location" column where each item is a data frame will cause
# write_json to write it as a nested structure.
chr_final$location <- select(chr_final, chromosome, start, end)

chr_final <- arrange(chr_final, chromosome, start, end) |>
  select(-chromosome, -start, -end) |>
  # Put "type" first
  relocate(type)

chr_features_file <- file.path(dir_output, "chromosome_features.json")
write_json(chr_final, chr_features_file, pretty = TRUE)

if (UPLOAD_TO_SYNAPSE) {
  syn_file <- File(chr_features_file, parent = UPLOAD_SYNID)
  syn_file <- synStore(
    syn_file,
    forceVersion = FALSE,
    used = c(id_map_synid, gtf_url),
    executed = github_url
  )
}


# 5. Gene structure file -------------------------------------------------------

# 5a: The gene structure file will contain info from canonical transcripts only,
# from only the genes that have associated variants
gtf <- subset(gtf, gene_symbol %in% variants$gene_symbol)

# Check: the gtf subset should contain all symbols that exist in the variants,
# and only those symbols
stopifnot(variants$gene_symbol %in% gtf$gene_symbol)
stopifnot(gtf$gene_symbol %in% variants$gene_symbol)


## 5b. TSS and TES -------------------------------------------------------------

# TSS should be start coord of transcript on + strand, end coord on - strand
# TES should be end coord of transcript on + strand, start coord on - strand
transcripts <- subset(gtf, type == "transcript")

# Check: There should be exactly one row per transcript
stopifnot(length(transcripts) == length(unique(transcripts$transcript_id)))

tss_df <- as.data.frame(transcripts) |>
  select(all_of(gtf_cols))|>

  # Move start and end columns into long format so we have two rows per
  # transcript: one for the start site and one for the end site, renaming the
  # coordinates for both to "start":
  #   ... ensembl_gene_id    start    end
  #   ... ENSG000001         10       20
  # becomes
  #   ... ensembl_gene_id    type     start
  #   ... ENSG000001         "start"  10
  #   ... ENSG000001         "end"    20
  tidyr::pivot_longer(
    cols = c(start, end),
    names_to = "type",
    values_to = "start"
  ) |>

  # Add end coordinate (equal to start coordinate), and add TSS/TES type based
  # on strand
  mutate(
    end = start,
    type = case_when(
      type == "start" & strand == "+" ~ "transcription-start-site",
      type == "start" & strand == "-" ~ "transcription-end-site",
      type == "end" & strand == "+" ~ "transcription-end-site",
      type == "end" & strand == "-" ~ "transcription-start-site",
      .default = NULL
    )
  )

# Check: There shouldn't be any NULL types
stopifnot(!is.null(tss_df$type))

# Check: There should be exactly two sites per gene
stopifnot(table(tss_df$ensembl_gene_id) == 2)


## 5c. Exons -------------------------------------------------------------------

# Keep as a GRanges object so we can do overlap checks
exons <- subset(gtf, type == "exon")

# Check: there shouldn't be any overlapping exon regions in a given gene
exons_by_gene <- split(exons, exons$gene_id)
stopifnot(lengths(exons_by_gene) == lengths(reduce(exons_by_gene)))

# Convert to df with the correct columns
exons_df <- as.data.frame(exons) |>
  select(all_of(gtf_cols), type)


## 5d. UTRs --------------------------------------------------------------------

three_prime <- "three_prime_utr"
five_prime <- "five_prime_utr"

utrs <- subset(gtf, type %in% c(five_prime, three_prime))

# Check: there shouldn't be any overlapping UTR regions
utrs_by_gene <- split(utrs, utrs$gene_id)
stopifnot(lengths(utrs_by_gene) == lengths(reduce(utrs_by_gene)))

# Rename the UTR type labels
utrs_df <- as.data.frame(utrs) |>
  select(all_of(gtf_cols), type) |>
  mutate(
    utr_type = recode_values(
      type,
      five_prime ~ "5'",
      three_prime ~ "3'"
    ),
    type = "utr"
  )

# Check: there shouldn't be any NULL utr_types
stopifnot(!is.null(utrs_df$utr_type))


## 5e. Write to JSON -----------------------------------------------------------

# Same as above, all columns are combined but NA values are skipped during
# write_json, so each type of data will have a different set of keys in the JSON.
gene_struct <- purrr::list_rbind(list(tss_df, exons_df, utrs_df)) |>
  mutate(strand = ifelse(strand == "+", "positive", "negative"))

# Pull Ensembl gene IDs into the variants df
var_struct <- merge(variants, ens_id_map, by = "gene_symbol")

# Create the "item" structure as a column of data frames so it is written as
# a nested structure
gene_struct_final <- purrr::list_rbind(list(gene_struct, var_struct))
gene_struct_final$item <- select(
  gene_struct_final, type, utr_type, variant_id, start, end
)

# Combine into one entry per gene
gene_struct_final <- gene_struct_final |>
  select(ensembl_gene_id, gene_symbol, strand, item) |>
  group_by(ensembl_gene_id, gene_symbol) |>
  summarize(
    strand = unique(na.omit(strand)),
    items = list(item),
    .groups = "drop"
  ) |>
  arrange(ensembl_gene_id)

# Check: All variant gene symbols should be present in the gene struct
stopifnot(variants$gene_symbol %in% gene_struct_final$gene_symbol)

# Check: There should be exactly one row per gene
stopifnot(
  nrow(gene_struct_final) == length(unique(gene_struct_final$ensembl_gene_id))
)

gene_structure_file <- file.path(dir_output, "gene_structure.json")
write_json(gene_struct_final, gene_structure_file, pretty = TRUE)

if (UPLOAD_TO_SYNAPSE) {
  syn_file <- File(gene_structure_file, parent = UPLOAD_SYNID)
  syn_file <- synStore(
    syn_file,
    forceVersion = FALSE,
    used = c(id_map_synid, gtf_url, gene_info_url, transcript_info_url),
    executed = github_url
  )
}
