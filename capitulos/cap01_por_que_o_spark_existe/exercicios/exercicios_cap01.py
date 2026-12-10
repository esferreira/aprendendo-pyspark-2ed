"""Esqueletos dos exercicios do Capitulo 1."""

from pyspark.sql import DataFrame


def recomendar_ferramenta(
    tamanho_gb: float,
    precisa_cluster: bool,
    ecossistema_lakehouse: bool,
) -> str:
    """(Verde) Escolhe entre 'pyspark', 'duckdb_ou_polars' ou 'pandas'."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 1.")


def resumir_entregues_pyspark(df_pedidos: DataFrame) -> DataFrame:
    """(Amarelo) Resume quantidade de pedidos entregues por regiao."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 1.")


def diagnosticar_antipadrao_sessao(
    num_arquivos: int, tempo_subida_s: float
) -> dict[str, object]:
    """(Vermelho) Quantifica o desperdicio de abrir 1 SparkSession por arquivo."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 1.")
