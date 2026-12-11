"""Esqueletos dos exercicios do Capitulo 13."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession


def inspecionar_otimizacoes_catalyst(df: DataFrame) -> dict[str, object]:
    """(Verde) Aplica constant folding, filtro e projecao e retorna diagnostico do explain."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 13.")


def comparar_planos_filtro_limpo_vs_funcao(
    df: DataFrame,
    patrimonio_minimo: float,
) -> dict[str, object]:
    """(Amarelo) Compara filtro direto vs. filtro com expressao aritmetica e devolve planos."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 13.")


def medir_coalescencia_aqe(spark: SparkSession, df: DataFrame) -> dict[str, object]:
    """(Vermelho) Compara particoes de saida do groupBy com AQE desligado vs. ligado."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 13.")
