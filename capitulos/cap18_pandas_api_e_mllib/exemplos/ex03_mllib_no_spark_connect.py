"""Exemplo 3 do Cap. 18: pyspark.ml sobre Spark Connect vs falha real de pyspark.mllib."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))


_SCRIPT_REMOTO_CONNECT = """
import json
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.mllib.classification import LogisticRegressionWithLBFGS
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.utils import is_remote

spark = SparkSession.builder.remote("local[2]").appName("cap18_ex03_ml_connect").getOrCreate()
try:
    df = (
        spark.range(0, 1000, 1, numPartitions=2)
        .withColumn("risco", ((F.col("id") * F.lit(17)) % F.lit(10)).cast("double"))
        .withColumn("ticket_medio", F.lit(40.0) + (F.lit(9.0) - F.col("risco")) * F.lit(18.0))
        .withColumn("dias_inativo", F.lit(3.0) + F.col("risco") * F.lit(6.0))
        .withColumn("label_base", F.when(F.col("risco") >= F.lit(6.0), F.lit(1.0)).otherwise(F.lit(0.0)))
        # Sobreposicao deterministica (~9%) para refletir acuracia nao trivial em dados reais
        .withColumn(
            "label",
            F.when((F.col("id") % F.lit(11)) == F.lit(0), F.lit(1.0) - F.col("label_base"))
            .otherwise(F.col("label_base")),
        )
        .drop("label_base")
    )
    treino, teste = df.randomSplit([0.8, 0.2], seed=42)

    pipe = Pipeline(
        stages=[
            VectorAssembler(inputCols=["ticket_medio", "dias_inativo"], outputCol="features_raw"),
            StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True),
            LogisticRegression(featuresCol="features", labelCol="label", maxIter=20, regParam=0.01),
        ]
    )
    modelo = pipe.fit(treino)
    preds = modelo.transform(teste)
    acc = float(
        MulticlassClassificationEvaluator(
            labelCol="label", predictionCol="prediction", metricName="accuracy"
        ).evaluate(preds)
    )

    erro_mllib_connect = ""
    try:
        # Chamada real da API RDD legada pyspark.mllib dentro da sessao Spark Connect
        LogisticRegressionWithLBFGS.train(treino.rdd)
    except Exception as exc:
        erro_mllib_connect = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    print(
        json.dumps(
            {
                "is_remote": bool(is_remote()),
                "classe_sessao": f"{type(spark).__module__}.{type(spark).__name__}",
                "modulo_lr": LogisticRegression.__module__,
                "acuracia_connect": round(acc, 4),
                "n_teste": int(preds.count()),
                "erro_mllib_connect": erro_mllib_connect,
            }
        )
    )
finally:
    spark.stop()
"""


def demonstrar_ml_no_spark_connect() -> dict[str, object]:
    """Executa pyspark.ml em processo isolado com Spark Connect remote('local[2]')."""
    proc = subprocess.run(
        [sys.executable, "-c", _SCRIPT_REMOTO_CONNECT],
        capture_output=True,
        text=True,
        check=False,
        cwd=str(RAIZ_REPO),
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"Subprocesso Spark Connect falhou (exit={proc.returncode}):\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    linhas_json = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip().startswith("{")]
    if not linhas_json:
        raise RuntimeError(f"Saida JSON ausente:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")
    return json.loads(linhas_json[-1])


def main() -> None:
    res = demonstrar_ml_no_spark_connect()
    print(f"Sessao remota (is_remote)                : {res['is_remote']}")
    print(f"Classe SparkSession                      : {res['classe_sessao']}")
    print(f"Pipeline pyspark.ml executado no Connect : True (modulo={res['modulo_lr']}, acuracia={res['acuracia_connect']}, teste={res['n_teste']})")
    print(f"Chamada real LogisticRegressionWithLBFGS : {res['erro_mllib_connect']}")


if __name__ == "__main__":
    main()
