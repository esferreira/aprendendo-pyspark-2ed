"""Exercicios do Capitulo 18 — implemente os 3 desafios abaixo."""

from __future__ import annotations

from pyspark.sql import DataFrame


def resumir_com_indice_seguro(df_spark: DataFrame) -> dict[str, float]:
    """[VERDE] Agrega media de `valor` por `segmento` via pyspark.pandas com indice `distributed`."""
    raise NotImplementedError(
        "Implemente `resumir_com_indice_seguro` usando ps.option_context('compute.default_index_type', 'distributed')."
    )


def treinar_e_avaliar_churn(df_clientes: DataFrame) -> dict[str, object]:
    """[AMARELO] Treina Pipeline pyspark.ml (StringIndexer/OHE/VectorAssembler/Scaler/LR) sem vazamento."""
    raise NotImplementedError(
        "Implemente `treinar_e_avaliar_churn` montando Pipeline completo no conjunto de treino."
    )


def decidir_estrategia_e_modelar(
    df_eventos: DataFrame,
    limiar_linhas_locais: int = 10_000,
) -> dict[str, object]:
    """[VERMELHO] Agrega no Spark e escolhe NumPy local (<= limiar) ou pyspark.ml (> limiar)."""
    raise NotImplementedError(
        "Implemente `decidir_estrategia_e_modelar` agregando com `agregar_features_clientes` antes da decisao."
    )
