"""Esqueletos dos exercicios do Capitulo 12."""

from __future__ import annotations

from pathlib import Path
from pyspark.sql import DataFrame, SparkSession


def gravar_e_auditar_versoes_delta(
    spark: SparkSession,
    df_v0: DataFrame,
    df_v1: DataFrame,
    pasta_tabela: Path | str,
) -> dict[str, int]:
    """(Verde) Grava v0 (overwrite) e v1 (append), rele via versionAsOf e conta versoes."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 12.")


def executar_merge_idempotente(
    spark: SparkSession,
    pasta_tabela: Path | str,
    df_lote: DataFrame,
    coluna_chave: str,
) -> dict[str, int]:
    """(Amarelo) Executa MERGE upsert por coluna_chave retornando linhas e versao atual."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 12.")


def evoluir_schema_e_compactar(
    spark: SparkSession,
    pasta_tabela: Path | str,
    df_extra: DataFrame,
) -> dict[str, object]:
    """(Vermelho) Grava df_extra com mergeSchema=true, executa OPTIMIZE e retorna metricas."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 12.")
