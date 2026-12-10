"""Esqueletos dos exercicios do Capitulo 2 para o leitor implementar."""

from pyspark.sql import DataFrame, SparkSession


def criar_dataframe_cidades(spark: SparkSession) -> DataFrame:
    """(Verde) Cria um DataFrame com 3 cidades brasileiras."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 2.")


def resumo_ambiente_sessao(spark: SparkSession) -> dict[str, object]:
    """(Amarelo) Le versao, particoes de shuffle e contagem filtrada."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 2.")


def diagnosticar_sessao(spark: SparkSession) -> dict[str, object]:
    """(Vermelho) Diagnostica versao e modo (classico vs connect) de forma portatil."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 2.")
