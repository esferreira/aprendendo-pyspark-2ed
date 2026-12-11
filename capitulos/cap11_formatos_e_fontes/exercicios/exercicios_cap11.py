"""Esqueletos dos exercicios do Capitulo 11."""

from pathlib import Path
from pyspark.sql import DataFrame, SparkSession


def salvar_e_ler_parquet_com_poda(
    spark: SparkSession,
    df: DataFrame,
    pasta_saida: Path | str,
    patrimonio_minimo: float,
) -> tuple[DataFrame, str]:
    """(Verde) Grava Parquet Snappy, rele selecionando 2 colunas + filtro e retorna plano."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 11.")


def gravar_particionado_controlado(
    df: DataFrame,
    pasta_saida: Path | str,
    coluna_particao: str,
    max_registros_por_arquivo: int,
) -> dict[str, int]:
    """(Amarelo) Grava particionado respeitando limite maxRecordsPerFile."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 11.")


def diagnosticar_e_compactar_small_files(
    spark: SparkSession,
    pasta_origem: Path | str,
    pasta_destino: Path | str,
    num_arquivos_alvo: int = 1,
) -> dict[str, int | float]:
    """(Vermelho) Mede small files na origem, compacta para destino e confere contagem."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 11.")
