"""Solucoes oficiais (gabarito) dos exercicios do Capitulo 13."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from capitulos.cap13_lendo_o_plano.exemplos._comum_cap13 import capturar_plano


def inspecionar_otimizacoes_catalyst(df: DataFrame) -> dict[str, object]:
    """(Verde) Aplica constant folding, filtro e projecao e retorna diagnostico do explain."""
    fator_milhao = F.lit(1000) * F.lit(1000)
    consulta = (
        df.withColumn("patrimonio_milhoes", F.col("VL_PATRIM_LIQ") / fator_milhao)
        .filter(F.col("VL_PATRIM_LIQ") >= F.lit(1_000_000_000.0))
        .select("CNPJ_FUNDO_CLASSE", "patrimonio_milhoes")
    )
    plano_ext = capturar_plano(consulta, mode="extended")
    plano_fmt = capturar_plano(consulta, mode="formatted")
    trecho_otimizado = plano_ext.split("== Optimized Logical Plan ==")[-1].split("== Physical Plan ==")[0]
    dobrou = ("1000000" in trecho_otimizado) or ("1.0E6" in trecho_otimizado)
    return {
        "contem_parsed": "== Parsed Logical Plan ==" in plano_ext,
        "contem_optimized": "== Optimized Logical Plan ==" in plano_ext,
        "contem_physical": "== Physical Plan ==" in plano_ext,
        "dobrou_constante": dobrou,
        "plano_formatted": plano_fmt,
    }


def comparar_planos_filtro_limpo_vs_funcao(
    df: DataFrame,
    patrimonio_minimo: float,
) -> dict[str, object]:
    """(Amarelo) Compara filtro direto vs. filtro com expressao aritmetica e devolve planos."""
    df_limpo = df.filter(F.col("VL_PATRIM_LIQ") >= F.lit(patrimonio_minimo)).select(
        "CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ"
    )
    df_funcao = df.filter((F.col("VL_PATRIM_LIQ") + F.lit(0.0)) >= F.lit(patrimonio_minimo)).select(
        "CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ"
    )
    return {
        "df_limpo": df_limpo,
        "df_funcao": df_funcao,
        "plano_limpo": capturar_plano(df_limpo, mode="formatted"),
        "plano_funcao": capturar_plano(df_funcao, mode="formatted"),
    }


def medir_coalescencia_aqe(spark: SparkSession, df: DataFrame) -> dict[str, object]:
    """(Vermelho) Compara particoes de saida do groupBy com AQE desligado vs. ligado."""
    orig_parts = spark.conf.get("spark.sql.shuffle.partitions", "200")
    orig_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    orig_coal = spark.conf.get("spark.sql.adaptive.coalescePartitions.enabled", "true")
    try:
        spark.conf.set("spark.sql.shuffle.partitions", "100")
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        agg_off = df.groupBy("DT_COMPTC").agg(F.count("*").alias("n"))
        linhas_off = sorted((str(r["DT_COMPTC"]), int(r["n"])) for r in agg_off.collect())
        parts_off = int(agg_off.rdd.getNumPartitions())

        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        agg_on = df.groupBy("DT_COMPTC").agg(F.count("*").alias("n"))
        linhas_on = sorted((str(r["DT_COMPTC"]), int(r["n"])) for r in agg_on.collect())
        parts_on = int(agg_on.rdd.getNumPartitions())

        return {
            "particoes_aqe_off": parts_off,
            "particoes_aqe_on": parts_on,
            "reduziu_particoes": parts_on < parts_off,
            "linhas_iguais": linhas_off == linhas_on,
        }
    finally:
        spark.conf.set("spark.sql.shuffle.partitions", orig_parts)
        spark.conf.set("spark.sql.adaptive.enabled", orig_aqe)
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", orig_coal)
