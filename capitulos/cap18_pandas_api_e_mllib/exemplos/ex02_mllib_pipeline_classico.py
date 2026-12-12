"""Exemplo 2 do Cap. 18: Pipeline classico da MLlib (pyspark.ml) com StringIndexer, OneHotEncoder e LogisticRegression."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap18_pandas_api_e_mllib.exemplos._comum_cap18 import (
    agregar_features_clientes,
    gerar_transacoes_clientes,
)


def demonstrar_pipeline_mllib(spark: SparkSession) -> dict[str, object]:
    """Treina Pipeline Estimator/Transformer sobre features de clientes e avalia em teste."""
    df_eventos = gerar_transacoes_clientes(spark, n_linhas=100_000, n_clientes=2_000, particoes=4)
    df_clientes = agregar_features_clientes(df_eventos)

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
        outputCol="features_brutas",
    )
    scaler = StandardScaler(
        inputCol="features_brutas",
        outputCol="features",
        withMean=True,
        withStd=True,
    )
    lr = LogisticRegression(featuresCol="features", labelCol="label", maxIter=25, regParam=0.01)

    pipeline = Pipeline(stages=[idx_seg, idx_canal, ohe, assembler, scaler, lr])
    modelo = pipeline.fit(treino)
    predicoes = modelo.transform(teste)

    eval_auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
    eval_acc = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy"
    )

    auc = round(float(eval_auc.evaluate(predicoes)), 4)
    acuracia = round(float(eval_acc.evaluate(predicoes)), 4)
    amostra = [
        {
            "id_cliente": int(r["id_cliente"]),
            "segmento": str(r["segmento"]),
            "label": float(r["label"]),
            "prediction": float(r["prediction"]),
        }
        for r in predicoes.select("id_cliente", "segmento", "label", "prediction")
        .orderBy("id_cliente")
        .limit(3)
        .collect()
    ]

    return {
        "n_clientes_total": df_clientes.count(),
        "n_treino": treino.count(),
        "n_teste": teste.count(),
        "estagios_pipeline": [type(s).__name__ for s in pipeline.getStages()],
        "auc_roc": auc,
        "acuracia_teste": acuracia,
        "amostra_predicoes": amostra,
    }


def main() -> None:
    spark = criar_sessao("cap18_ex02_mllib_pipeline", master="local[2]", particoes_shuffle=4)
    try:
        res = demonstrar_pipeline_mllib(spark)
        print(f"Clientes agregados : {res['n_clientes_total']} (treino={res['n_treino']}, teste={res['n_teste']})")
        print(f"Estagios do Pipeline: {res['estagios_pipeline']}")
        print(f"Area Under ROC      : {res['auc_roc']}")
        print(f"Acuracia em teste   : {res['acuracia_teste']}")
        print(f"Primeiras predicoes : {res['amostra_predicoes']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
