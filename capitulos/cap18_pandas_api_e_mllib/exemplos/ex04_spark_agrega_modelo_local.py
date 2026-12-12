"""Exemplo 4 do Cap. 18: Spark agrega em escala -> modelo treina em memoria local."""

from __future__ import annotations

from pathlib import Path
import sys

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
    medir_mediana_alternada,
    treinar_logistica_numpy,
)


def demonstrar_agregar_spark_modelar_local(spark: SparkSession) -> dict[str, object]:
    """Compara treino distribuido pyspark.ml vs treino local NumPy apos agregacao em Spark."""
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
            pdf_treino = treino_df.select(*cols_num, "label").toPandas()
            pdf_teste = teste_df.select(*cols_num, "label").toPandas()

            X_tr = pdf_treino[cols_num].to_numpy(dtype=float)
            y_tr = pdf_treino["label"].to_numpy(dtype=float)
            X_te = pdf_teste[cols_num].to_numpy(dtype=float)
            y_te = pdf_teste["label"].to_numpy(dtype=float)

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

            def _rodar_local_numpy() -> float:
                res_np = treinar_logistica_numpy(X_tr, y_tr, X_te, y_te, l2=0.01, max_iter=25)
                return float(res_np["acuracia_teste"])

            medianas, resultados = medir_mediana_alternada(
                [("mllib_distribuido", _rodar_mllib), ("numpy_local", _rodar_local_numpy)],
                rodadas=3,
                aquecer=True,
            )
        finally:
            treino_df.unpersist()
            teste_df.unpersist()
    finally:
        df_clientes.unpersist()

    razao = round(medianas["mllib_distribuido"] / max(medianas["numpy_local"], 1e-6), 1)
    return {
        "n_eventos": int(n_eventos),
        "n_clientes": int(n_clientes),
        "fator_reducao": round(n_eventos / max(n_clientes, 1), 1),
        "memoria_pandas_kb": round(bytes_pandas / 1024.0, 2),
        "mediana_mllib_s": medianas["mllib_distribuido"],
        "mediana_numpy_s": medianas["numpy_local"],
        "razao_tempo": razao,
        "acuracia_mllib": float(resultados["mllib_distribuido"]),
        "acuracia_numpy": float(resultados["numpy_local"]),
    }


def main() -> None:
    spark = criar_sessao("cap18_ex04_spark_local_ml", master="local[2]", particoes_shuffle=4)
    try:
        res = demonstrar_agregar_spark_modelar_local(spark)
        print(
            f"Reducao no Spark       : {res['n_eventos']} eventos -> {res['n_clientes']} clientes "
            f"({res['fator_reducao']}x menor; {res['memoria_pandas_kb']} KB em pandas)"
        )
        print(f"Mediana pyspark.ml     : {res['mediana_mllib_s']:.4f} s (acuracia={res['acuracia_mllib']})")
        print(f"Mediana NumPy local    : {res['mediana_numpy_s']:.4f} s (acuracia={res['acuracia_numpy']})")
        print(f"Ganho do modelo local  : {res['razao_tempo']}x mais rapido em tabela agregada de 2.000 clientes")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
