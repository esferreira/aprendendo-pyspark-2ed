"""Esqueletos dos exercicios do Capitulo 4."""

from pathlib import Path
from pyspark.sql import DataFrame, SparkSession, types as T


def ler_pedidos_com_schema(spark: SparkSession, caminho_csv: Path | str) -> DataFrame:
    """(Verde) Le pedidos_varejo.csv com StructType explicito (sem inferSchema)."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 4.")


def limpar_ceps_e_valores(df_bruto: DataFrame) -> DataFrame:
    """(Amarelo) Padroniza CEP com 8 digitos e trata ''/'N/A' apenas em categoria."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 4.")


def separar_validos_e_corrompidos(
    spark: SparkSession, caminho_csv: Path | str, esquema_com_corrupt: T.StructType
) -> dict[str, int]:
    """(Vermelho) Le em modo PERMISSIVE e conta linhas validas vs corrompidas."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 4.")
