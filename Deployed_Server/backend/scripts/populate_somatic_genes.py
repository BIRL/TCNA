"""
Expands the cosmic_genes table to every COSMIC Cancer Gene Census gene with
somatic mutations (SOMATIC = y), links each one to TCNA's genes table, and
stores its chromosome position in both genome builds (GRCh37 and GRCh38).

What it does
  1. Adds these columns to cosmic_genes (only if they are missing):
       ensembl_id      Ensembl gene ID without version, e.g. ENSG00000141510
       germline        1 if COSMIC also reports germline mutations, else 0
       tcna_gene_id    genes.id of the matching TCNA gene (NULL if TCNA has none)
       chromosome      chromosome (1-22, X, Y), the same in both builds
       grch37_start, grch37_stop, grch37_band    position in GRCh37
       grch38_start, grch38_stop, grch38_band    position in GRCh38
  2. Loads all SOMATIC = y genes from the Cancer Gene Census (germline-only
     genes are left out). Existing rows, such as the 8 demo genes used by the
     Mutation CV page, are updated in place, so that page keeps working.
  3. Matches genes to TCNA by Ensembl ID (GRCh38, the build TCNA uses), not by
     symbol, so renamed genes (e.g. COSMIC SEPT9 = TCNA SEPTIN9) are not missed.
  4. Checks that the GRCh37 and GRCh38 Census files list the same somatic
     genes; only their positions should differ.

Usage (from backend/scripts):
  python3 populate_somatic_genes.py \
      --census38 ~/cosmic/Cosmic_CancerGeneCensus_v104_GRCh38.tsv \
      --census37 ~/cosmic/Cosmic_CancerGeneCensus_v104_GRCh37.tsv \
      --genes38  ~/cosmic/Cosmic_Genes_v104_GRCh38.tsv

  The files may also be the .tsv.gz versions.

Database connection: set these environment variables, or the local defaults
below are used (they do not affect the live site):
  TCNA_DB_HOST, TCNA_DB_PORT, TCNA_DB_USER, TCNA_DB_PASSWORD, TCNA_DB_NAME
"""
import argparse
import os
import sys

import pandas as pd
import pymysql

# COSMIC's Genes file maps a few Census genes to an Ensembl ID that the GDC
# annotation used by TCNA has since replaced. Fixed by hand after checking.
ENSEMBL_OVERRIDES = {
    "HIST1H3B": "ENSG00000286522",  # TCNA symbol: H3C2
}

NEW_COLUMNS = {
    "ensembl_id": "VARCHAR(50) NULL",
    "germline": "TINYINT(1) NOT NULL DEFAULT 0",
    "tcna_gene_id": "INT NULL",
    "chromosome": "VARCHAR(5) NULL",
    "grch37_start": "INT NULL",
    "grch37_stop": "INT NULL",
    "grch37_band": "VARCHAR(20) NULL",
    "grch38_start": "INT NULL",
    "grch38_stop": "INT NULL",
    "grch38_band": "VARCHAR(20) NULL",
}


def read_tsv(path):
    df = pd.read_csv(path, sep="\t", dtype=str)
    df.columns = df.columns.str.strip()
    for col in df.columns:
        df[col] = df[col].str.strip()
    return df


def somatic_only(census):
    return census[census["SOMATIC"] == "y"].copy()


def build_somatic_genes(census38_path, census37_path, genes38_path):
    """Return a DataFrame with one row per somatic Census gene."""
    somatic = somatic_only(read_tsv(census38_path))
    somatic37 = somatic_only(read_tsv(census37_path))

    only38 = set(somatic["GENE_SYMBOL"]) - set(somatic37["GENE_SYMBOL"])
    only37 = set(somatic37["GENE_SYMBOL"]) - set(somatic["GENE_SYMBOL"])
    if only38 or only37:
        sys.exit(
            "The GRCh37 and GRCh38 files list different somatic genes "
            f"(only GRCh38: {sorted(only38)}, only GRCh37: {sorted(only37)}). "
            "Check that both files are from the same COSMIC release."
        )

    # Positions: GRCh38 from the main file, GRCh37 joined by gene symbol.
    somatic = somatic.rename(columns={
        "GENOME_START": "grch38_start", "GENOME_STOP": "grch38_stop", "CHR_BAND": "grch38_band",
    })
    pos37 = somatic37[["GENE_SYMBOL", "GENOME_START", "GENOME_STOP", "CHR_BAND"]].rename(columns={
        "GENOME_START": "grch37_start", "GENOME_STOP": "grch37_stop", "CHR_BAND": "grch37_band",
    })
    somatic = somatic.merge(pos37, on="GENE_SYMBOL", how="left")

    # Ensembl IDs come from the GRCh38 Genes file. COSMIC gene IDs differ
    # between builds, so the Genes file must be the same build as census38.
    cosmic_ids = read_tsv(genes38_path)[["COSMIC_GENE_ID", "GENE_ACCESSION"]]
    somatic = somatic.merge(cosmic_ids, on="COSMIC_GENE_ID", how="left")

    # GENE_ACCESSION looks like ENSG00000141510.17; immunoglobulin and T-cell
    # receptor loci (IGH, TRA, ...) have NCBI_ IDs and stay unmatched.
    accession = somatic["GENE_ACCESSION"].fillna("")
    somatic["ensembl_id"] = accession.str.split(".").str[0].where(
        accession.str.startswith("ENSG"), None
    )
    for symbol, ensembl_id in ENSEMBL_OVERRIDES.items():
        somatic.loc[somatic["GENE_SYMBOL"] == symbol, "ensembl_id"] = ensembl_id

    somatic["germline"] = (somatic["GERMLINE"] == "y").astype(int)
    return somatic


def get_connection():
    return pymysql.connect(
        host=os.environ.get("TCNA_DB_HOST", "localhost"),
        port=int(os.environ.get("TCNA_DB_PORT", "3306")),
        user=os.environ.get("TCNA_DB_USER", "tcna"),
        password=os.environ.get("TCNA_DB_PASSWORD", "tcna_local"),
        database=os.environ.get("TCNA_DB_NAME", "tcna_cancer_db"),
        cursorclass=pymysql.cursors.DictCursor,
    )


def ensure_columns(cur, database):
    """Add the new columns if missing (works on both MariaDB and MySQL)."""
    cur.execute(
        "SELECT column_name AS c FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = 'cosmic_genes'",
        (database,),
    )
    existing = {row["c"].lower() for row in cur.fetchall()}
    for column, definition in NEW_COLUMNS.items():
        if column not in existing:
            cur.execute(f"ALTER TABLE cosmic_genes ADD COLUMN {column} {definition}")
            print(f"  Added column {column}")

    cur.execute(
        "SELECT COUNT(*) AS n FROM information_schema.statistics "
        "WHERE table_schema = %s AND table_name = 'cosmic_genes' "
        "AND index_name = 'idx_cosmic_tcna_gene'",
        (database,),
    )
    if cur.fetchone()["n"] == 0:
        cur.execute("CREATE INDEX idx_cosmic_tcna_gene ON cosmic_genes (tcna_gene_id)")
        print("  Added index idx_cosmic_tcna_gene")


def text(value):
    return None if pd.isna(value) or value == "" else value


def number(value):
    return None if pd.isna(value) or value == "" else int(value)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    parser.add_argument("--census38", required=True, help="Cosmic_CancerGeneCensus_v104_GRCh38.tsv(.gz)")
    parser.add_argument("--census37", required=True, help="Cosmic_CancerGeneCensus_v104_GRCh37.tsv(.gz)")
    parser.add_argument("--genes38", required=True, help="Cosmic_Genes_v104_GRCh38.tsv(.gz)")
    args = parser.parse_args()

    somatic = build_somatic_genes(args.census38, args.census37, args.genes38)
    print(f"Somatic genes in the Cancer Gene Census: {len(somatic)} (same list in GRCh37 and GRCh38)")

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            database = conn.db.decode() if isinstance(conn.db, bytes) else conn.db
            ensure_columns(cur, database)

            cur.execute("SELECT id, ensembl_id FROM genes WHERE ensembl_id IS NOT NULL")
            tcna_ids = {row["ensembl_id"].split(".")[0]: row["id"] for row in cur.fetchall()}
            somatic["tcna_gene_id"] = somatic["ensembl_id"].map(tcna_ids)

            rows = [
                (
                    r["GENE_SYMBOL"], text(r.get("NAME")), number(r.get("TIER")),
                    text(r.get("ROLE_IN_CANCER")), text(r.get("MUTATION_TYPES")),
                    text(r.get("TUMOUR_TYPES_SOMATIC")), text(r["ensembl_id"]),
                    int(r["germline"]), number(r["tcna_gene_id"]), text(r.get("CHROMOSOME")),
                    number(r["grch37_start"]), number(r["grch37_stop"]), text(r["grch37_band"]),
                    number(r["grch38_start"]), number(r["grch38_stop"]), text(r["grch38_band"]),
                )
                for _, r in somatic.iterrows()
            ]
            columns = [
                "gene_symbol", "gene_name", "tier", "role_in_cancer", "mutation_types",
                "tumour_types_somatic", "ensembl_id", "germline", "tcna_gene_id", "chromosome",
                "grch37_start", "grch37_stop", "grch37_band",
                "grch38_start", "grch38_stop", "grch38_band",
            ]
            updates = ", ".join(f"{c} = VALUES({c})" for c in columns[1:])
            cur.executemany(
                f"INSERT INTO cosmic_genes ({', '.join(columns)}) "
                f"VALUES ({', '.join(['%s'] * len(columns))}) "
                f"ON DUPLICATE KEY UPDATE {updates}",
                rows,
            )
        conn.commit()
    finally:
        conn.close()

    matched = somatic["tcna_gene_id"].notna()
    print(f"Loaded {len(rows)} genes into cosmic_genes.")
    print(f"  Matched to a TCNA gene: {matched.sum()}")
    print(f"  Also germline:          {int(somatic['germline'].sum())}")
    unmatched = somatic.loc[~matched, "GENE_SYMBOL"].tolist()
    if unmatched:
        print(f"  Not in TCNA ({len(unmatched)}): {', '.join(unmatched)}")


if __name__ == "__main__":
    main()
