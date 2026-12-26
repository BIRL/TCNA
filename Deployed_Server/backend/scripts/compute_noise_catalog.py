"""
Builds the gene_cv_catalog table behind "A Catalog of Noise Mutations in Cancer".

For every gene, in every cancer type (TCGA project), separately for tumor and
normal samples, it stores the raw coefficient of variation of expression:

    CV = standard deviation / mean * 100      (same formula as cv.py)

for all three normalizations (TPM, FPKM, FPKM-UQ). Like cv.py, the CV is 0 when
there is only one sample or the mean is 0. Raw values are used (no log
transform), matching TCNA's own noise metric.

The catalog's two modes both read this table:
  noise-wise  every gene, ranked by raw CV
  somatic     the COSMIC somatic genes (cosmic_genes, from populate_somatic_genes.py)

The table is computed once from gene_expressions. It works through the genes in
chunks so progress is shown, and it can be stopped and re-run: chunks already
finished are skipped (use --rebuild to recompute everything).

Usage (from backend/scripts):
  python3 compute_noise_catalog.py            # build, or finish an interrupted build
  python3 compute_noise_catalog.py --rebuild  # start over from scratch

Database connection: same environment variables and local defaults as
populate_somatic_genes.py (TCNA_DB_HOST, TCNA_DB_PORT, TCNA_DB_USER,
TCNA_DB_PASSWORD, TCNA_DB_NAME).
"""
import argparse
import os
import time

import pymysql

CHUNK_GENES = 2000

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS gene_cv_catalog (
    cancer_type_id INT NOT NULL,
    sample_type    VARCHAR(10) NOT NULL,          -- 'tumor' or 'normal'
    gene_id        INT NOT NULL,                  -- genes.id
    n_samples      INT NOT NULL,
    mean_tpm       DOUBLE NULL,
    cv_tpm         DOUBLE NULL,
    mean_fpkm      DOUBLE NULL,
    cv_fpkm        DOUBLE NULL,
    mean_fpkm_uq   DOUBLE NULL,
    cv_fpkm_uq     DOUBLE NULL,
    PRIMARY KEY (cancer_type_id, sample_type, gene_id),
    KEY idx_catalog_gene (gene_id),
    -- let the catalog page read the noisiest genes without sorting everything
    KEY idx_catalog_cv_tpm (sample_type, cv_tpm),
    KEY idx_catalog_cv_fpkm (sample_type, cv_fpkm),
    KEY idx_catalog_cv_fpkm_uq (sample_type, cv_fpkm_uq)
)
"""

# CV exactly as cv.py: std (ddof=1) / mean * 100, and 0 for a single sample
# or a zero mean. NULL expression values are skipped, as pandas does.
def cv_sql(column):
    return (
        f"CASE WHEN COUNT(e.{column}) > 1 AND AVG(e.{column}) <> 0 "
        f"THEN STDDEV_SAMP(e.{column}) / AVG(e.{column}) * 100 ELSE 0 END"
    )


# Each chunk is computed with a plain SELECT, which reads without locking, and
# then written in a second step. (A single INSERT ... SELECT would lock every
# expression row it reads, tens of millions per chunk, and MariaDB runs out of
# lock memory: error 1206.)
SELECT_CHUNK = f"""
SELECT s.cancer_type_id                AS cancer_type_id,
       LOWER(s.sample_type)            AS sample_type,
       e.gene_id                       AS gene_id,
       COUNT(*)                        AS n_samples,
       AVG(e.tpm)     AS mean_tpm,     {cv_sql("tpm")}     AS cv_tpm,
       AVG(e.fpkm)    AS mean_fpkm,    {cv_sql("fpkm")}    AS cv_fpkm,
       AVG(e.fpkm_uq) AS mean_fpkm_uq, {cv_sql("fpkm_uq")} AS cv_fpkm_uq
FROM gene_expressions e
JOIN samples s ON s.id = e.sample_id
WHERE e.gene_id BETWEEN %s AND %s
  AND s.cancer_type_id IS NOT NULL
  AND LOWER(s.sample_type) IN ('tumor', 'normal')
GROUP BY s.cancer_type_id, LOWER(s.sample_type), e.gene_id
"""

COLUMNS = ("cancer_type_id", "sample_type", "gene_id", "n_samples", "mean_tpm", "cv_tpm",
           "mean_fpkm", "cv_fpkm", "mean_fpkm_uq", "cv_fpkm_uq")
INSERT_ROWS = """
INSERT INTO gene_cv_catalog
    (cancer_type_id, sample_type, gene_id, n_samples,
     mean_tpm, cv_tpm, mean_fpkm, cv_fpkm, mean_fpkm_uq, cv_fpkm_uq)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""
INSERT_BATCH = 5000


def get_connection():
    return pymysql.connect(
        host=os.environ.get("TCNA_DB_HOST", "localhost"),
        port=int(os.environ.get("TCNA_DB_PORT", "3306")),
        user=os.environ.get("TCNA_DB_USER", "tcna"),
        password=os.environ.get("TCNA_DB_PASSWORD", "tcna_local"),
        database=os.environ.get("TCNA_DB_NAME", "tcna_cancer_db"),
        cursorclass=pymysql.cursors.DictCursor,
    )


def main():
    parser = argparse.ArgumentParser(description="Compute raw CVs of all genes into gene_cv_catalog.")
    parser.add_argument("--rebuild", action="store_true", help="drop and recompute the whole table")
    args = parser.parse_args()

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            if args.rebuild:
                cur.execute("DROP TABLE IF EXISTS gene_cv_catalog")
            cur.execute(CREATE_TABLE)

            cur.execute("SELECT MIN(id) AS lo, MAX(id) AS hi FROM genes")
            bounds = cur.fetchone()
            if bounds["lo"] is None:
                print("The genes table is empty; nothing to do.")
                return
            chunks = [
                (start, min(start + CHUNK_GENES - 1, bounds["hi"]))
                for start in range(bounds["lo"], bounds["hi"] + 1, CHUNK_GENES)
            ]

            # A chunk is done if it has rows; the last chunk written may be
            # partial if the script was stopped, so it is always redone.
            cur.execute(
                "SELECT DISTINCT FLOOR((gene_id - %s) / %s) AS chunk FROM gene_cv_catalog",
                (bounds["lo"], CHUNK_GENES),
            )
            done = sorted(int(row["chunk"]) for row in cur.fetchall())
            if done:
                cur.execute(
                    "DELETE FROM gene_cv_catalog WHERE gene_id BETWEEN %s AND %s",
                    chunks[done[-1]],
                )
                conn.commit()
                done = set(done[:-1])
                print(f"Resuming: {len(done)} of {len(chunks)} chunks already done.")

            started = time.time()
            for index, (lo, hi) in enumerate(chunks):
                if index in done:
                    continue
                cur.execute(SELECT_CHUNK, (lo, hi))
                rows = [tuple(row[c] for c in COLUMNS) for row in cur.fetchall()]
                for start in range(0, len(rows), INSERT_BATCH):
                    cur.executemany(INSERT_ROWS, rows[start:start + INSERT_BATCH])
                conn.commit()
                elapsed = time.time() - started
                print(
                    f"  Genes {lo:,}-{hi:,}: {len(rows):,} rows "
                    f"({index + 1}/{len(chunks)} chunks, {elapsed / 60:.1f} min so far)",
                    flush=True,
                )

            cur.execute(
                "SELECT COUNT(*) AS n_rows, COUNT(DISTINCT gene_id) AS n_genes, "
                "COUNT(DISTINCT cancer_type_id) AS n_types FROM gene_cv_catalog"
            )
            summary = cur.fetchone()
    finally:
        conn.close()

    print(
        f"Done. gene_cv_catalog has {summary['n_rows']:,} rows: "
        f"{summary['n_genes']:,} genes across {summary['n_types']} cancer types."
    )


if __name__ == "__main__":
    main()
