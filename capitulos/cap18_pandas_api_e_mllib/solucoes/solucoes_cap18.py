"""Solucoes oficiais do Capitulo 18 — pandas API on Spark e MLlib."""

from __future__ import annotations

import pyspark.pandas as ps
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame

from capitulos.cap18_pandas_api_e_mllib.exemplos._comum_cap18 import (
    agregar_features_clientes,
    treinar_logistica_numpy,
)


def resumir_com_indice_seguro(df_spark: DataFrame) -> dict[str, float]:
    """[VERDE] Agrega media de `valor` por `segmento` via pyspark.pandas com indice `distributed`."""
    with ps.option_context("compute.default_index_type", "distributed"):
        psdf = df_spark.pandas_api()
        resumo = psdf.groupby("segmento")["valor"].mean().round(2).sort_index().to_pandas()
    return {str(k): float(v) for k, v in resumo.items()}


def treinar_e_avaliar_churn(df_clientes: DataFrame) -> dict[str, object]:
    """[AMARELO] Treina Pipeline pyspark.ml (StringIndexer/OHE/VectorAssembler/Scaler/LR) sem vazamento."""
    treino, teste = df_clientes.randomSplit([0.8, 0.2], seed=42)

    idx_seg = StringIndexer(inputCol="segmento", outputCol="segmento_idx", handleInvalid="keep")
    idx_canal = StringIndexer(inputCol="canal", outputCol="canal_idx", handleInvalid="keep")
    ohe = OneHotEncoder(
        inputCols=["segmento_idx", "canal_idx"],
        outputCols=["segmento_ohe", "canal_ohe"],
    )
    assembler = VectorAssembler(
        inputCols=[
            "qtd_pedidos",
            "ticket_medio",
            "dias_inativo_medio",
            "chamados_medio",
            "segmento_ohe",
            "canal_ohe",
        ],
        outputCol="features_raw",
    )
    scaler = StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True)
    lr = LogisticRegression(featuresCol="features", labelCol="label", maxIter=25, regParam=0.01)

    pipeline = Pipeline(stages=[idx_seg, idx_canal, ohe, assembler, scaler, lr])
    modelo = pipeline.fit(treino)
    predicoes = modelo.transform(teste)

    auc = float(BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(predicoes))
    acc = float(
        MulticlassClassificationEvaluator(
            labelCol="label", predictionCol="prediction", metricName="accuracy"
        ).evaluate(predicoes)
    )
    return {
        "modelo": modelo,
        "auc_roc": round(auc, 4),
        "acuracia": round(acc, 4),
        "n_teste": int(teste.count()),
    }


def decidir_estrategia_e_modelar(
    df_eventos: DataFrame,
    limiar_linhas_locais: int = 10_000,
) -> dict[str, object]:
    """[VERMELHO] Agrega no Spark e escolhe NumPy local (<= limiar) ou pyspark.ml (> limiar)."""
    df_agg = agregar_features_clientes(df_eventos).cache()
    try:
        n_agregado = int(df_agg.count())
        treino, teste = df_agg.randomSplit([0.8, 0.2], seed=42)
        cols_num = ["qtd_pedidos", "ticket_medio", "dias_inativo_medio", "chamados_medio"]

        if n_agregado <= limiar_linhas_locais:
            pdf_tr = treino.select(*cols_num, "label").toPandas()
            pdf_te = teste.select(*cols_num, "label").toPandas()
            res_np = treinar_logistica_numpy(
                pdf_tr[cols_num].to_numpy(dtype=float),
                pdf_tr["label"].to_numpy(dtype=float),
                pdf_te[cols_num].to_numpy(dtype=float),
                pdf_te["label"].to_numpy(dtype=float),
                l2=0.01,
                max_iter=25,
            )
            return {
                "modo": "local_numpy",
                "n_agregado": n_agregado,
                "acuracia": float(res_np["acuracia_teste"]),
            }

        pipe = Pipeline(
            stages=[
                VectorAssembler(inputCols=cols_num, outputCol="features_raw"),
                StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True),
                LogisticRegression(featuresCol="features", labelCol="label", maxIter=25, regParam=0.01),
            ]
        )
        modelo = pipe.fit(treino)
        preds = modelo.transform(teste)
        acc = float(
            MulticlassClassificationEvaluator(
                labelCol="label", predictionCol="prediction", metricName="accuracy"
            ).evaluate(preds)
        )
        return {
            "modo": "mllib_spark",
            "n_agregado": n_agregado,
            "acuracia": round(acc, 4),
        }
    finally:
        df_agg.unpersist()
