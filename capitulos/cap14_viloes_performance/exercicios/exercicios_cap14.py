"""Esqueletos dos exercicios do Capitulo 14."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession


def evitar_shuffle_com_broadcast(
    df_fatos: DataFrame,
    df_dim: DataFrame,
    limite_patrimonio: float,
) -> dict[str, object]:
    """(Verde) Filtra antes do join e aplica BroadcastHashJoin sobre DT_COMPTC."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 14.")


def join_com_salting(
    df_fatos: DataFrame,
    df_dim: DataFrame,
    coluna_chave: str,
    coluna_id: str,
    num_salts: int = 8,
) -> DataFrame:
    """(Amarelo) Divide skew de join replicando a dimensao em num_salts baldes e agregando por chave."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 14.")


def auditar_cache_e_liberar(spark: SparkSession, df: DataFrame) -> dict[str, object]:
    """(Vermelho) Audita persist/Storage UI antes da acao, em uso e apos unpersist."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 14.")
