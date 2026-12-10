"""Esqueletos dos exercicios do Capitulo 8."""

from pyspark.sql import DataFrame, SparkSession


def filtrar_pedidos_sql_seguro(
    spark: SparkSession, df_pedidos: DataFrame, nome_regiao: str
) -> DataFrame:
    """(Verde) Consulta SQL parametrizada com args={} evitando SQL injection."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 8.")


def resumir_com_pipe_sql(spark: SparkSession, df_pedidos: DataFrame) -> DataFrame:
    """(Amarelo) Conta pedidos entregues por regiao usando SQL Pipe Syntax (|>)."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 8.")


def provar_equivalencia_sql_df(
    spark: SparkSession, df_pedidos: DataFrame
) -> dict[str, object]:
    """(Vermelho) Compara planos fisicos entre SQL e DataFrame para a mesma agregacao."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 8.")
