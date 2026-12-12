"""Exercicios do Capitulo 20 — implemente os 3 desafios de entrevista abaixo."""

from __future__ import annotations

from pyspark.sql import DataFrame


def top_n_por_categoria_com_empate(df_vendas: DataFrame, n: int = 2) -> DataFrame:
    """[VERDE] Limpa nulos/negativos e retorna Top-N por categoria preservando empates com dense_rank()."""
    raise NotImplementedError(
        "Implemente `top_n_por_categoria_com_empate` filtrando invalidos e usando Window com dense_rank()."
    )


def enriquecer_sem_explosao_de_join(df_pedidos: DataFrame, df_promos: DataFrame) -> DataFrame:
    """[AMARELO] Pre-agrega promocoes sem chave nula, faz left broadcast join e calcula valor_liquido."""
    raise NotImplementedError(
        "Implemente `enriquecer_sem_explosao_de_join` pre-agregando `df_promos` antes do join."
    )


def construir_sessoes_de_usuario(df_cliques: DataFrame, limite_minutos: int = 30) -> DataFrame:
    """[VERMELHO] Agrupa cliques em sessoes por id_usuario quebrando somente para lacunas > limite_minutos."""
    raise NotImplementedError(
        "Implemente `construir_sessoes_de_usuario` usando Window + lag + soma acumulada."
    )
