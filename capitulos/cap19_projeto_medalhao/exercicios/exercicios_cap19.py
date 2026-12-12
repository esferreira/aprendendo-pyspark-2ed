"""Exercicios do Capitulo 19 — implemente os 3 desafios abaixo."""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame

from capitulos.cap19_projeto_medalhao.exemplos._medalhao_core import ConfigMedalhao


def deduplicar_pedidos_mais_recentes(df_bronze: DataFrame) -> DataFrame:
    """[VERDE] Mantem exatamente o evento mais recente por id_pedido usando Window deterministica."""
    raise NotImplementedError(
        "Implemente `deduplicar_pedidos_mais_recentes` usando Window ordenada por ts_atualizacao DESC."
    )


def separar_prata_e_quarentena(
    df_dedup: DataFrame,
    df_clientes: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """[AMARELO] Tipa com try_cast, enriquece via broadcast left join e roteia invalidos para Quarentena."""
    raise NotImplementedError(
        "Implemente `separar_prata_e_quarentena` retornando (df_prata, df_quarentena)."
    )


def executar_medalhao_ponta_a_ponta(
    df_raw: DataFrame,
    df_clientes: DataFrame,
    cfg: ConfigMedalhao,
    logger: logging.Logger,
) -> dict[str, object]:
    """[VERMELHO] Orquestra Bronze -> Prata/Quarentena -> Ouro com assertSchemaEqual e reconciliacao."""
    raise NotImplementedError(
        "Implemente `executar_medalhao_ponta_a_ponta` validando contratos e emitindo log JSON."
    )
