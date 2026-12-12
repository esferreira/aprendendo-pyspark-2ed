"""Esqueletos dos exercicios do Capitulo 17."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Mapping

from pyspark.sql import DataFrame


def filtrar_e_padronizar_pedidos(
    df: DataFrame,
    valor_minimo: float = 0.0,
) -> DataFrame:
    """(Verde) Mantem pedidos pagos acima do valor minimo e padroniza uf/categoria."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 17.")


def validar_contrato_e_resumir(
    df: DataFrame,
    df_esperado: DataFrame,
    taxa_imposto: float = 0.10,
) -> DataFrame:
    """(Amarelo) Resume receita por categoria e valida schema e dados contra o esperado."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 17.")


def executar_job_observavel_com_plot(
    df_bruto: DataFrame,
    pasta_saida: Path,
    env: Mapping[str, str] | None = None,
    logger: logging.Logger | None = None,
) -> dict[str, object]:
    """(Vermelho) Carrega config por env, executa pipeline puro, gera plot HTML e log JSON."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 17.")
