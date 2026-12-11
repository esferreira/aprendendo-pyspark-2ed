"""Exemplo 3 do Cap. 13: Adaptive Query Execution (AQE) antes vs. depois da acao."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap13_lendo_o_plano.exemplos._comum_cap13 import (
    capturar_plano,
    capturar_plano_executado,
    carregar_cvm_cap13,
)


def demonstrar_aqe_em_tempo_real(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
) -> dict[str, object]:
    """Mostra coalescencia de particoes (200 -> poucas) e conversao SortMergeJoin -> BroadcastHashJoin."""
    configs_orig = {
        k: spark.conf.get(k, None)
        for k in (
            "spark.sql.shuffle.partitions",
            "spark.sql.adaptive.enabled",
            "spark.sql.adaptive.coalescePartitions.enabled",
            "spark.sql.autoBroadcastJoinThreshold",
        )
    }

    try:
        df_cvm = carregar_cvm_cap13(spark, caminho_csv)
        df_base = df_cvm.select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ").cache()
        df_base.count()

        # Experimento A: Coalescencia de 200 particoes de shuffle
        spark.conf.set("spark.sql.shuffle.partitions", "200")
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        agg_off = df_base.groupBy("DT_COMPTC").agg(
            F.count("*").alias("qtd"), F.sum("VL_PATRIM_LIQ").alias("soma_pl")
        )
        agg_off.collect()
        particoes_off = agg_off.rdd.getNumPartitions()

        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        agg_on = df_base.groupBy("DT_COMPTC").agg(
            F.count("*").alias("qtd"), F.sum("VL_PATRIM_LIQ").alias("soma_pl")
        )
        plano_antes_coalesce = capturar_plano(agg_on, mode="simple")
        agg_on.collect()
        particoes_on = agg_on.rdd.getNumPartitions()
        plano_depois_coalesce = capturar_plano_executado(agg_on)

        # Experimento B: SortMergeJoin no plano inicial -> BroadcastHashJoin no plano final via AQE
        # Desliga broadcast estatico e usa DataFrame agregado pequeno apos shuffle (tamanho conhecido em runtime)
        spark.conf.set("spark.sql.shuffle.partitions", "20")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        # Forca o AQE a considerar broadcast em runtime mesmo com broadcast estatico desligado
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "10485760")

        lado_esq = df_base.groupBy("CNPJ_FUNDO_CLASSE").agg(
            F.max("VL_PATRIM_LIQ").alias("pl_max")
        )
        lado_dir = (
            df_base.filter(F.col("VL_PATRIM_LIQ") >= F.lit(5_000_000_000.0))
            .groupBy("CNPJ_FUNDO_CLASSE")
            .agg(F.count("*").alias("dias_acima_5b"))
        )
        df_join = lado_esq.join(lado_dir, on="CNPJ_FUNDO_CLASSE", how="inner")

        plano_join_antes = capturar_plano(df_join, mode="simple")
        total_join = len(df_join.collect())
        plano_join_depois = capturar_plano_executado(df_join)

        configs_aqe = {
            "spark.sql.adaptive.enabled": spark.conf.get("spark.sql.adaptive.enabled"),
            "spark.sql.adaptive.coalescePartitions.enabled": spark.conf.get(
                "spark.sql.adaptive.coalescePartitions.enabled"
            ),
            "spark.sql.adaptive.coalescePartitions.parallelismFirst": spark.conf.get(
                "spark.sql.adaptive.coalescePartitions.parallelismFirst"
            ),
            "spark.sql.adaptive.skewJoin.enabled": spark.conf.get(
                "spark.sql.adaptive.skewJoin.enabled"
            ),
            "spark.sql.adaptive.coalescePartitions.maxReducerPartitionsPerTask": spark.conf.get(
                "spark.sql.adaptive.coalescePartitions.maxReducerPartitionsPerTask"
            ),
        }

        df_base.unpersist()
        return {
            "particoes_aqe_off": int(particoes_off),
            "particoes_aqe_on": int(particoes_on),
            "plano_antes_coalesce": plano_antes_coalesce,
            "plano_depois_coalesce": plano_depois_coalesce,
            "total_join": int(total_join),
            "plano_join_antes": plano_join_antes,
            "plano_join_depois": plano_join_depois,
            "configs_aqe": configs_aqe,
        }
    finally:
        for k, v in configs_orig.items():
            if v is None:
                spark.conf.unset(k)
            else:
                spark.conf.set(k, v)
        spark.conf.unset("spark.sql.adaptive.autoBroadcastJoinThreshold")


def main() -> None:
    spark = criar_sessao("cap13_ex03_aqe", master="local[2]", particoes_shuffle=4)
    try:
        res = demonstrar_aqe_em_tempo_real(spark)
        print("Configs AQE ativas no Spark 4.3.0:", res["configs_aqe"])
        print(
            f"\n1) Coalescencia pos-shuffle (shuffle.partitions=200): "
            f"AQE OFF={res['particoes_aqe_off']} particoes -> AQE ON={res['particoes_aqe_on']} particao(oes)"
        )
        print("\n--- Plano ANTES da acao (isFinalPlan=false) ---")
        print(res["plano_antes_coalesce"].strip())
        print("\n--- Plano EXECUTADO apos acao (isFinalPlan=true + AQEShuffleRead coalesced) ---")
        print(res["plano_depois_coalesce"].strip())

        print(f"\n2) Conversao dinamica de Join em runtime (linhas={res['total_join']}):")
        print("   Inicial contem SortMergeJoin?  ", "SortMergeJoin" in res["plano_join_antes"])
        print("   Final contem BroadcastHashJoin?", "BroadcastHashJoin" in res["plano_join_depois"])
        print("\n--- Plano do Join EXECUTADO (Final Plan vs Initial Plan) ---")
        print(res["plano_join_depois"].strip())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
