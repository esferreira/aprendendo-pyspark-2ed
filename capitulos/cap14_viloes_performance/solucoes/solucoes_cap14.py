"""Solucoes oficiais (gabarito) dos exercicios do Capitulo 14."""

from __future__ import annotations

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from capitulos.cap14_viloes_performance.exemplos._comum_cap14 import (
    capturar_plano_executado,
    listar_storage,
)


def evitar_shuffle_com_broadcast(
    df_fatos: DataFrame,
    df_dim: DataFrame,
    limite_patrimonio: float,
) -> dict[str, object]:
    """(Verde) Filtra antes do join e aplica BroadcastHashJoin sobre DT_COMPTC."""
    df_res = (
        df_fatos.filter(F.col("VL_PATRIM_LIQ") >= limite_patrimonio)
        .join(F.broadcast(df_dim), on="DT_COMPTC", how="inner")
        .groupBy("DT_COMPTC")
        .agg(
            F.count("*").alias("qtd"),
            F.round(F.sum("VL_PATRIM_LIQ"), 2).alias("soma_pl"),
        )
        .orderBy("DT_COMPTC")
    )
    linhas = df_res.collect()
    return {
        "df": df_res,
        "linhas": linhas,
        "plano": capturar_plano_executado(df_res),
    }


def join_com_salting(
    df_fatos: DataFrame,
    df_dim: DataFrame,
    coluna_chave: str,
    coluna_id: str,
    num_salts: int = 8,
) -> DataFrame:
    """(Amarelo) Divide skew de join replicando a dimensao em num_salts baldes e agregando por chave."""
    df_fatos_salt = df_fatos.withColumn(
        "_salt", F.pmod(F.col(coluna_id), F.lit(num_salts))
    )
    df_dim_rep = df_dim.withColumn(
        "_salt", F.explode(F.sequence(F.lit(0), F.lit(num_salts - 1)))
    )
    return (
        df_fatos_salt.join(df_dim_rep, on=[coluna_chave, "_salt"], how="inner")
        .drop("_salt")
        .groupBy(coluna_chave)
        .agg(
            F.count("*").alias("qtd"),
            F.round(F.sum("valor"), 2).alias("soma_valor"),
        )
        .orderBy(coluna_chave)
    )


def auditar_cache_e_liberar(spark: SparkSession, df: DataFrame) -> dict[str, object]:
    """(Vermelho) Audita persist/Storage UI antes da acao, em uso e apos unpersist."""
    df_cached = df.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        storage_level = str(df_cached.storageLevel)
        rdds_antes = len(listar_storage(spark))
        total_linhas = int(df_cached.count())
        soma_pl = float(
            df_cached.agg(F.round(F.sum("VL_PATRIM_LIQ"), 2)).collect()[0][0] or 0.0
        )
        storage_ativo = listar_storage(spark)
        rdds_ativo = len(storage_ativo)
        memoria_ativa = sum(int(r.get("memoryUsed", 0) or 0) for r in storage_ativo)
    finally:
        df_cached.unpersist(blocking=True)

    storage_apos = listar_storage(spark)
    memoria_apos = sum(int(r.get("memoryUsed", 0) or 0) for r in storage_apos)
    return {
        "storage_level": storage_level,
        "rdds_antes": rdds_antes,
        "total_linhas": total_linhas,
        "soma_pl": soma_pl,
        "rdds_ativo": rdds_ativo,
        "memoria_ativa_bytes": int(memoria_ativa),
        "memoria_apos_unpersist_bytes": int(memoria_apos),
    }
