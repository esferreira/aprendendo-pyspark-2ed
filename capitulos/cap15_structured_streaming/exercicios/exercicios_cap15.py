"""Esqueletos dos exercicios do Capitulo 15."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession


def ingerir_incremental_available_now(
    spark: SparkSession,
    pasta_entrada: Path,
    pasta_saida: Path,
    pasta_checkpoint: Path,
) -> dict[str, object]:
    """(Verde) Processa JSON incrementalmente com availableNow=True e checkpoint."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 15.")


def agregar_janelas_com_watermark(
    spark: SparkSession,
    pasta_entrada: Path,
    pasta_saida: Path,
    pasta_checkpoint: Path,
) -> dict[str, object]:
    """(Amarelo) Agrega janelas de 10 minutos com watermark de 10 minutos em modo append."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 15.")


def deduplicar_e_persistir_stream(
    spark: SparkSession,
    pasta_entrada: Path,
    pasta_saida: Path,
    pasta_checkpoint: Path,
) -> dict[str, object]:
    """(Vermelho) Remove duplicatas com dropDuplicatesWithinWatermark e grava Parquet."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 15.")
