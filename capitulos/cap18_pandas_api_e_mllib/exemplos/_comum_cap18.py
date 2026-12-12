"""Utilitarios compartilhados e gerador sintetico deterministico do Capitulo 18."""

from __future__ import annotations

import statistics
import time
from typing import Callable

import numpy as np
from pyspark.sql import DataFrame, SparkSession, functions as F


def gerar_transacoes_clientes(
    spark: SparkSession,
    n_linhas: int = 100_000,
    n_clientes: int = 2_000,
    particoes: int = 4,
) -> DataFrame:
    """Gera eventos sinteticos de clientes de forma distribuida com spark.range().

    Cada evento possui padrao deterministico correlacionado a `churn` para permitir
    treino e avaliacao reprodutiveis tanto no Spark ML quanto em NumPy local.
    """
    base = spark.range(0, n_linhas, 1, numPartitions=particoes).withColumnRenamed("id", "id_evento")
    df = (
        base.withColumn("id_cliente", (F.col("id_evento") % F.lit(n_clientes)).cast("int"))
        .withColumn(
            "segmento",
            F.when((F.col("id_cliente") % F.lit(3)) == 0, F.lit("Varejo"))
            .when((F.col("id_cliente") % F.lit(3)) == 1, F.lit("Corporativo"))
            .otherwise(F.lit("Parceiro")),
        )
        .withColumn(
            "canal",
            F.when((F.col("id_cliente") % F.lit(2)) == 0, F.lit("App"))
            .otherwise(F.lit("Web")),
        )
        # Clientes com id_cliente % 5 >= 3 concentram mais dias inativos, chamados e menor valor
        .withColumn("risco_base", ((F.col("id_cliente") * F.lit(17)) % F.lit(10)).cast("double"))
        .withColumn(
            "valor",
            F.round(
                F.lit(40.0)
                + (F.lit(9.0) - F.col("risco_base")) * F.lit(18.0)
                + ((F.col("id_evento") % F.lit(13)) * F.lit(3.5)),
                2,
            ),
        )
        .withColumn(
            "dias_desde_ultima",
            (
                F.lit(3)
                + F.col("risco_base").cast("int") * F.lit(6)
                + (F.col("id_evento") % F.lit(5)).cast("int")
            ),
        )
        .withColumn(
            "chamados_suporte",
            ((F.col("risco_base") / F.lit(2.5)).cast("int") + (F.col("id_evento") % F.lit(2)).cast("int")),
        )
        .withColumn(
            "churn",
            F.when(
                (F.col("risco_base") >= F.lit(6.0)) | ((F.col("id_cliente") % F.lit(7)) == 0),
                F.lit(1.0),
            ).otherwise(F.lit(0.0)),
        )
        .drop("risco_base")
    )
    return df


def agregar_features_clientes(df_eventos: DataFrame) -> DataFrame:
    """Agrega eventos brutos em um registro por cliente (reducao de cardinalidade para modelagem)."""
    return (
        df_eventos.groupBy("id_cliente", "segmento", "canal")
        .agg(
            F.count("*").alias("qtd_pedidos"),
            F.round(F.avg("valor"), 2).alias("ticket_medio"),
            F.round(F.avg("dias_desde_ultima"), 2).alias("dias_inativo_medio"),
            F.round(F.avg("chamados_suporte"), 2).alias("chamados_medio"),
            F.max("churn").alias("label"),
        )
        .orderBy("id_cliente")
    )


def medir_mediana_alternada(
    funcoes: list[tuple[str, Callable[[], object]]],
    rodadas: int = 3,
    aquecer: bool = True,
) -> tuple[dict[str, float], dict[str, object]]:
    """Mede mediana de tempo em ordem alternada com warm-up fora do cronometro."""
    ultimos_resultados: dict[str, object] = {}
    if aquecer:
        for nome, fn in funcoes:
            ultimos_resultados[nome] = fn()

    amostras: dict[str, list[float]] = {nome: [] for nome, _ in funcoes}
    for rodada in range(rodadas):
        ordem = funcoes if rodada % 2 == 0 else list(reversed(funcoes))
        for nome, fn in ordem:
            t0 = time.perf_counter()
            ultimos_resultados[nome] = fn()
            amostras[nome].append(time.perf_counter() - t0)

    medianas = {nome: round(float(statistics.median(tempos)), 4) for nome, tempos in amostras.items()}
    return medianas, ultimos_resultados


def treinar_logistica_numpy(
    X_treino: np.ndarray,
    y_treino: np.ndarray,
    X_teste: np.ndarray,
    y_teste: np.ndarray,
    l2: float = 1e-2,
    max_iter: int = 25,
) -> dict[str, object]:
    """Regressao logistica L2 via Newton/IRLS com padronizacao calculada apenas no treino."""
    media = X_treino.mean(axis=0)
    desvio = np.where(X_treino.std(axis=0) > 1e-12, X_treino.std(axis=0), 1.0)

    def _padronizar_com_vies(matriz: np.ndarray) -> np.ndarray:
        norm = (matriz - media) / desvio
        return np.hstack([np.ones((norm.shape[0], 1), dtype=float), norm])

    X_tr = _padronizar_com_vies(X_treino.astype(float))
    X_te = _padronizar_com_vies(X_teste.astype(float))
    y_tr = y_treino.astype(float)
    y_te = y_teste.astype(float)

    pesos = np.zeros(X_tr.shape[1], dtype=float)
    reg = np.eye(X_tr.shape[1], dtype=float) * l2
    reg[0, 0] = 0.0  # nao regulariza intercepto

    for _ in range(max_iter):
        logits = np.clip(X_tr @ pesos, -30.0, 30.0)
        probs = 1.0 / (1.0 + np.exp(-logits))
        w = np.clip(probs * (1.0 - probs), 1e-6, None)
        grad = X_tr.T @ (probs - y_tr) + reg @ pesos
        hess = (X_tr.T * w) @ X_tr + reg
        passo = np.linalg.solve(hess, grad)
        pesos -= passo
        if float(np.max(np.abs(passo))) < 1e-6:
            break

    logits_te = np.clip(X_te @ pesos, -30.0, 30.0)
    probs_te = 1.0 / (1.0 + np.exp(-logits_te))
    preds_te = (probs_te >= 0.5).astype(float)
    acuracia = float(np.mean(preds_te == y_te))
    return {
        "acuracia_teste": round(acuracia, 4),
        "n_treino": int(X_tr.shape[0]),
        "n_teste": int(X_te.shape[0]),
        "intercepto": round(float(pesos[0]), 4),
    }
