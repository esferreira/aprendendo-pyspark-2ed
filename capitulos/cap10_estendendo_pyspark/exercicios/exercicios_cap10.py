"""Esqueletos dos exercicios do Capitulo 10."""

from pathlib import Path
from pyspark.sql import DataFrame, SparkSession


def converter_udf_em_nativa(df_fundos: DataFrame) -> DataFrame:
    """(Verde) Substitui UDF Python por regexp_replace e when nativos."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 10.")


def criar_arrow_udf_score():
    """(Amarelo) Retorna uma @arrow_udf('double') vetorizada com pyarrow.compute."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 10.")


def registrar_e_executar_extensoes(
    spark: SparkSession, caminho_jsonl: Path | str
) -> dict[str, DataFrame]:
    """(Vermelho) Registra UDTF 'desdobrar_tags' e Python Data Source 'catalogo_jsonl'."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 10.")
