"""Exemplo 2 do Cap. 12: Time Travel (versionAsOf / RESTORE) e MERGE idempotente."""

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
    extrair_recorte_datas,
)

PASTA_BASE_PADRAO = Path("saidas/cap12/ex02_time_travel_e_merge")


def demonstrar_time_travel_e_merge(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_base: Path | str = PASTA_BASE_PADRAO,
    limite_cnpjs: int = 120,
) -> dict[str, object]:
    """Executa carga inicial (v0), MERGE upsert (v1), reexecucao idempotente (v2) e RESTORE (v3)."""
    raiz = Path(pasta_base)
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True, exist_ok=True)

    df_cvm = carregar_cvm_delta(spark, caminho_csv)
    df_recorte, datas = extrair_recorte_datas(df_cvm, limite_cnpjs=limite_cnpjs)

    # Versao 0: 100 primeiros CNPJs do recorte (simula carga D-1)
    cnpjs_all = [
        r["CNPJ_FUNDO_CLASSE"]
        for r in df_recorte.select("CNPJ_FUNDO_CLASSE")
        .distinct()
        .orderBy("CNPJ_FUNDO_CLASSE")
        .collect()
    ]
    cnpjs_iniciais = cnpjs_all[: max(10, len(cnpjs_all) - 20)]
    cnpjs_novos = cnpjs_all[len(cnpjs_iniciais) :]

    data_ref = datas[0]
    df_dia = df_recorte.filter(F.col("DT_COMPTC") == F.lit(data_ref).cast("date"))
    df_v0 = df_dia.filter(F.col("CNPJ_FUNDO_CLASSE").isin(cnpjs_iniciais)).cache()

    pasta_delta = raiz / "fundos_delta"
    df_v0.write.format("delta").mode("overwrite").save(str(pasta_delta))

    # Lote incremental: atualiza 15 CNPJs (+10% de VL_PATRIM_LIQ + nova data) e traz CNPJs novos
    cnpjs_atualizados = cnpjs_iniciais[:15]
    data_atu = datas[1] if len(datas) > 1 else data_ref
    df_atualizados = (
        df_v0.filter(F.col("CNPJ_FUNDO_CLASSE").isin(cnpjs_atualizados))
        .withColumn("DT_COMPTC", F.lit(data_atu).cast("date"))
        .withColumn("VL_PATRIM_LIQ", F.round(F.col("VL_PATRIM_LIQ") * F.lit(1.10), 2))
    )
    df_novos = df_dia.filter(F.col("CNPJ_FUNDO_CLASSE").isin(cnpjs_novos)).withColumn(
        "DT_COMPTC", F.lit(data_atu).cast("date")
    )
    df_lote = df_atualizados.unionByName(df_novos).cache()

    def _rodar_merge() -> None:
        tabela = DeltaTable.forPath(spark, str(pasta_delta))
        (
            tabela.alias("destino")
            .merge(
                df_lote.alias("origem"),
                "destino.CNPJ_FUNDO_CLASSE = origem.CNPJ_FUNDO_CLASSE",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    _rodar_merge()  # version 1
    resumo_v1 = spark.read.format("delta").load(str(pasta_delta)).agg(
        F.count("*").alias("n"), F.round(F.sum("VL_PATRIM_LIQ"), 2).alias("soma")
    ).collect()[0]

    # Prova de idempotencia: rodar o exato mesmo MERGE uma segunda vez (version 2)
    _rodar_merge()
    resumo_v2 = spark.read.format("delta").load(str(pasta_delta)).agg(
        F.count("*").alias("n"), F.round(F.sum("VL_PATRIM_LIQ"), 2).alias("soma")
    ).collect()[0]

    # Comparacao via Time Travel: v0 vs v1
    resumo_v0 = (
        spark.read.format("delta")
        .option("versionAsOf", 0)
        .load(str(pasta_delta))
        .agg(F.count("*").alias("n"), F.round(F.sum("VL_PATRIM_LIQ"), 2).alias("soma"))
        .collect()[0]
    )

    # RESTORE volta logicamente ao estado da versao 0 criando a versao 3
    spark.sql(f"RESTORE TABLE delta.`{pasta_delta.resolve().as_posix()}` TO VERSION AS OF 0")
    resumo_v3 = spark.read.format("delta").load(str(pasta_delta)).agg(
        F.count("*").alias("n"), F.round(F.sum("VL_PATRIM_LIQ"), 2).alias("soma")
    ).collect()[0]

    historico = [
        (r["version"], r["operation"], dict(r["operationMetrics"] or {}))
        for r in DeltaTable.forPath(spark, str(pasta_delta))
        .history()
        .select("version", "operation", "operationMetrics")
        .orderBy("version")
        .collect()
    ]

    df_v0.unpersist()
    df_lote.unpersist()
    return {
        "v0_n": int(resumo_v0["n"]),
        "v0_soma": float(resumo_v0["soma"] or 0.0),
        "v1_n": int(resumo_v1["n"]),
        "v1_soma": float(resumo_v1["soma"] or 0.0),
        "v2_n": int(resumo_v2["n"]),
        "v2_soma": float(resumo_v2["soma"] or 0.0),
        "v3_n": int(resumo_v3["n"]),
        "v3_soma": float(resumo_v3["soma"] or 0.0),
        "idempotente": int(resumo_v1["n"]) == int(resumo_v2["n"])
        and float(resumo_v1["soma"] or 0.0) == float(resumo_v2["soma"] or 0.0),
        "restore_igual_v0": int(resumo_v3["n"]) == int(resumo_v0["n"])
        and float(resumo_v3["soma"] or 0.0) == float(resumo_v0["soma"] or 0.0),
        "historico": historico,
    }


def main() -> None:
    spark = criar_sessao_delta("cap12_ex02_merge", master="local[2]", memoria_driver="512m")
    try:
        res = demonstrar_time_travel_e_merge(spark)
        print(f"Time Travel v0 (antes do MERGE) : n={res['v0_n']} | soma={res['v0_soma']:.2f}")
        print(f"Apos 1o MERGE (v1)              : n={res['v1_n']} | soma={res['v1_soma']:.2f}")
        print(f"Apos 2o MERGE identico (v2)     : n={res['v2_n']} | soma={res['v2_soma']:.2f}")
        print(f"Idempotencia (v1 == v2)         : {res['idempotente']}")
        print(f"Apos RESTORE TO VERSION 0 (v3)  : n={res['v3_n']} | soma={res['v3_soma']:.2f} | igual_v0={res['restore_igual_v0']}")
        print("--- Historico de transacoes ---")
        for ver, op, metrics in res["historico"]:
            extra = (
                f"upd={metrics.get('numTargetRowsUpdated')} ins={metrics.get('numTargetRowsInserted')}"
                if op == "MERGE"
                else f"files={metrics.get('numFiles') or metrics.get('numRestoredFiles')}"
            )
            print(f"  v{ver} | {op:<8} | {extra}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
