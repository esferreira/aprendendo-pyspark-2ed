"""Exemplo 4 do Cap. 12: Deletion Vectors (soft delete + REORG PURGE) e Liquid Clustering (CLUSTER BY)."""

from __future__ import annotations

from pathlib import Path
import shutil
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from capitulos.cap12_delta_lake.exemplos._delta_sessao import (
    carregar_cvm_delta,
    criar_sessao_delta,
)

PASTA_BASE_PADRAO = Path("saidas/cap12/ex04_dv_e_clustering")


def demonstrar_dv_e_liquid_clustering(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_base: Path | str = PASTA_BASE_PADRAO,
) -> dict[str, object]:
    """Executa DELETE com Deletion Vectors + REORG PURGE e cria tabela com CLUSTER BY."""
    raiz = Path(pasta_base)
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True, exist_ok=True)

    df_cvm = carregar_cvm_delta(spark, caminho_csv)
    df_amostra = df_cvm.limit(2000).coalesce(1).cache()
    n_inicial = df_amostra.count()

    # 1. Deletion Vectors
    pasta_dv = raiz / "tabela_dv"
    dv_path = pasta_dv.resolve().as_posix()
    df_amostra.write.format("delta").mode("overwrite").save(str(pasta_dv))
    spark.sql(
        f"ALTER TABLE delta.`{dv_path}` "
        "SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )

    cnpjs_apagar = [
        r["CNPJ_FUNDO_CLASSE"]
        for r in df_amostra.select("CNPJ_FUNDO_CLASSE")
        .distinct()
        .orderBy("CNPJ_FUNDO_CLASSE")
        .limit(5)
        .collect()
    ]
    tabela_dv = DeltaTable.forPath(spark, str(pasta_dv))
    tabela_dv.delete(F.col("CNPJ_FUNDO_CLASSE").isin(cnpjs_apagar))
    n_apos_delete = spark.read.format("delta").load(str(pasta_dv)).count()

    hist_delete = (
        tabela_dv.history(1)
        .select("operation", "operationMetrics")
        .collect()[0]
    )
    m_del = dict(hist_delete["operationMetrics"] or {})

    # REORG TABLE ... APPLY (PURGE) materializa fisicamente a remocao dos registros marcados
    reorg_row = spark.sql(
        f"REORG TABLE delta.`{dv_path}` APPLY (PURGE)"
    ).select("metrics.*").collect()[0]
    dv_stats = reorg_row["deletionVectorStats"]
    n_apos_reorg = spark.read.format("delta").load(str(pasta_dv)).count()

    # 2. Liquid Clustering (CLUSTER BY)
    pasta_lc = raiz / "tabela_liquid_clustering"
    lc_path = pasta_lc.resolve().as_posix()
    df_amostra.createOrReplaceTempView("vw_cvm_lc")
    spark.sql(
        f"CREATE OR REPLACE TABLE delta.`{lc_path}` "
        "USING DELTA "
        "CLUSTER BY (DT_COMPTC, CNPJ_FUNDO_CLASSE) "
        "AS SELECT * FROM vw_cvm_lc"
    )
    spark.sql(f"OPTIMIZE delta.`{lc_path}`")
    detalhe_1 = (
        DeltaTable.forPath(spark, str(pasta_lc))
        .detail()
        .select("clusteringColumns", "partitionColumns", "numFiles")
        .collect()[0]
    )

    # Evolui as colunas de clustering sem reescrever os diretorios em disco
    spark.sql(
        f"ALTER TABLE delta.`{lc_path}` "
        "CLUSTER BY (CNPJ_FUNDO_CLASSE)"
    )
    detalhe_2 = (
        DeltaTable.forPath(spark, str(pasta_lc))
        .detail()
        .select("clusteringColumns", "partitionColumns", "numFiles")
        .collect()[0]
    )
    n_lc = spark.read.format("delta").load(str(pasta_lc)).count()

    df_amostra.unpersist()
    return {
        "n_inicial": n_inicial,
        "n_apos_delete": n_apos_delete,
        "n_apos_reorg": n_apos_reorg,
        "dv_delete_metrics": {
            "numDeletionVectorsAdded": m_del.get("numDeletionVectorsAdded"),
            "numDeletedRows": m_del.get("numDeletedRows"),
            "numAddedFiles": m_del.get("numAddedFiles"),
            "numRemovedFiles": m_del.get("numRemovedFiles"),
            "numCopiedRows": m_del.get("numCopiedRows"),
        },
        "reorg_files_removed": int(reorg_row["numFilesRemoved"]),
        "reorg_files_added": int(reorg_row["numFilesAdded"]),
        "reorg_dv_removed": int(dv_stats["numDeletionVectorsRemoved"]) if dv_stats else 0,
        "reorg_dv_rows_removed": int(dv_stats["numDeletionVectorRowsRemoved"]) if dv_stats else 0,
        "lc_colunas_inicial": list(detalhe_1["clusteringColumns"]),
        "lc_particoes_hive": list(detalhe_1["partitionColumns"]),
        "lc_colunas_alteradas": list(detalhe_2["clusteringColumns"]),
        "n_lc": n_lc,
    }


def main() -> None:
    spark = criar_sessao_delta("cap12_ex04_dv_lc", master="local[2]", memoria_driver="512m")
    try:
        res = demonstrar_dv_e_liquid_clustering(spark)
        print(
            f"Deletion Vectors: linhas {res['n_inicial']} -> {res['n_apos_delete']} apos DELETE | "
            f"metrics={res['dv_delete_metrics']}"
        )
        print(
            f"REORG APPLY (PURGE): removidos={res['reorg_files_removed']} | "
            f"adicionados={res['reorg_files_added']} | dvs_purgados={res['reorg_dv_removed']} "
            f"(linhas={res['reorg_dv_rows_removed']}) | linhas_atuais={res['n_apos_reorg']}"
        )
        print(
            f"Liquid Clustering inicial: clusteringColumns={res['lc_colunas_inicial']} | "
            f"partitionColumns={res['lc_particoes_hive']} | linhas={res['n_lc']}"
        )
        print(f"Apos ALTER TABLE CLUSTER BY: clusteringColumns={res['lc_colunas_alteradas']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
