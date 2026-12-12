"""Exemplo 4 do Cap. 18: Spark agrega em escala -> compara pyspark.ml vs transferencia+treino local."""

from __future__ import annotations

from pathlib import Path
import statistics
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

import numpy as np
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap18_pandas_api_e_mllib.exemplos._comum_cap18 import (
    agregar_features_clientes,
    gerar_transacoes_clientes,
    treinar_logistica_numpy,
)


def demonstrar_agregar_spark_modelar_local(spark: SparkSession) -> dict[str, object]:
    """Compara treino distribuido pyspark.ml (L-BFGS L2) vs transferencia toPandas() + IRLS NumPy."""
    df_eventos = gerar_transacoes_clientes(spark, n_linhas=100_000, n_clientes=2_000, particoes=4)
    n_eventos = df_eventos.count()

    df_clientes = agregar_features_clientes(df_eventos).cache()
    try:
        n_clientes = df_clientes.count()
        treino_df, teste_df = df_clientes.randomSplit([0.8, 0.2], seed=42)
        treino_df.cache().count()
        teste_df.cache().count()

        try:
            pdf_clientes = df_clientes.toPandas()
            bytes_pandas = int(pdf_clientes.memory_usage(deep=True).sum())
            cols_num = ["qtd_pedidos", "ticket_medio", "dias_inativo_medio", "chamados_medio"]

            def _rodar_mllib() -> float:
                pipe = Pipeline(
                    stages=[
                        VectorAssembler(inputCols=cols_num, outputCol="features_raw"),
                        StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True),
                        LogisticRegression(featuresCol="features", labelCol="label", maxIter=25, regParam=0.01),
                    ]
                )
                modelo = pipe.fit(treino_df)
                preds = modelo.transform(teste_df)
                acc = MulticlassClassificationEvaluator(
                    labelCol="label", predictionCol="prediction", metricName="accuracy"
                ).evaluate(preds)
                return round(float(acc), 4)

            def _rodar_local_completo() -> dict[str, float]:
                t0 = time.perf_counter()
                pdf_treino = treino_df.select(*cols_num, "label").toPandas()
                pdf_teste = teste_df.select(*cols_num, "label").toPandas()
                t1 = time.perf_counter()

                X_tr = pdf_treino[cols_num].to_numpy(dtype=float)
                y_tr = pdf_treino["label"].to_numpy(dtype=float)
                X_te = pdf_teste[cols_num].to_numpy(dtype=float)
                y_te = pdf_teste["label"].to_numpy(dtype=float)
                res_np = treinar_logistica_numpy(X_tr, y_tr, X_te, y_te, l2=0.01, max_iter=25)
                t2 = time.perf_counter()
                return {
                    "t_to_pandas": t1 - t0,
                    "t_fit_numpy": t2 - t1,
                    "t_total": t2 - t0,
                    "acuracia": float(res_np["acuracia_teste"]),
                }

            # Warm-up fora do cronometro
            acc_ml = _rodar_mllib()
            res_loc = _rodar_local_completo()

            amostras_ml: list[float] = []
            amostras_tp: list[float] = []
            amostras_fit: list[float] = []
            amostras_loc_total: list[float] = []

            for rodada in range(3):
                if rodada % 2 == 0:
                    t_ml0 = time.perf_counter()
                    acc_ml = _rodar_mllib()
                    amostras_ml.append(time.perf_counter() - t_ml0)
                    res_loc = _rodar_local_completo()
                else:
                    res_loc = _rodar_local_completo()
                    t_ml0 = time.perf_counter()
                    acc_ml = _rodar_mllib()
                    amostras_ml.append(time.perf_counter() - t_ml0)

                amostras_tp.append(res_loc["t_to_pandas"])
                amostras_fit.append(res_loc["t_fit_numpy"])
                amostras_loc_total.append(res_loc["t_total"])
        finally:
            treino_df.unpersist()
            teste_df.unpersist()
    finally:
        df_clientes.unpersist()

    med_ml = round(float(statistics.median(amostras_ml)), 4)
    med_tp = round(float(statistics.median(amostras_tp)), 4)
    med_fit = round(float(statistics.median(amostras_fit)), 4)
    med_loc = round(float(statistics.median(amostras_loc_total)), 4)
    razao_total = round(med_ml / max(med_loc, 1e-6), 1)

    return {
        "n_eventos": int(n_eventos),
        "n_clientes": int(n_clientes),
        "fator_reducao": round(n_eventos / max(n_clientes, 1), 1),
        "memoria_pandas_kb": round(bytes_pandas / 1024.0, 2),
        "mediana_mllib_s": med_ml,
        "mediana_to_pandas_s": med_tp,
        "mediana_numpy_fit_s": med_fit,
        "mediana_local_total_s": med_loc,
        "razao_tempo_total": razao_total,
        "acuracia_mllib": float(acc_ml),
        "acuracia_numpy": float(res_loc["acuracia"]),
    }


def main() -> None:
    spark = criar_sessao("cap18_ex04_spark_local_ml", master="local[2]", particoes_shuffle=4)
    try:
        res = demonstrar_agregar_spark_modelar_local(spark)
        print(
            f"Reducao no Spark         : {res['n_eventos']} eventos -> {res['n_clientes']} clientes "
            f"({res['fator_reducao']}x menor; {res['memoria_pandas_kb']} KB em pandas)"
        )
        print(f"Mediana pyspark.ml (LBFGS): {res['mediana_mllib_s']:.4f} s (acuracia={res['acuracia_mllib']})")
        print(
            f"Mediana caminho local     : {res['mediana_local_total_s']:.4f} s "
            f"(toPandas={res['mediana_to_pandas_s']:.4f} s + IRLS NumPy={res['mediana_numpy_fit_s']:.4f} s | "
            f"acuracia={res['acuracia_numpy']})"
        )
        print(f"Ganho ponta a ponta       : ~{res['razao_tempo_total']}x mais rapido incluindo transferencia toPandas()")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
