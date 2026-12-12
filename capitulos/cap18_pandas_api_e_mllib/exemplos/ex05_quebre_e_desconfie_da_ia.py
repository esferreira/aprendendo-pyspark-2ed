"""Exemplo 5 do Cap. 18: Quebre de proposito (MLlib/pandas API) + Desconfie da IA."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

import pyspark.pandas as ps
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao


def executar_quebras_e_ia(spark: SparkSession) -> dict[str, object]:
    """Reproduz 3 erros classicos em ML/pandas API e corrige vazamento de dados (data leakage)."""
    df_treino_toy = spark.createDataFrame(
        [
            ("App", 120.0, 5.0, 0.0),
            ("App", 140.0, 8.0, 0.0),
            ("Web", 60.0, 40.0, 1.0),
            ("Web", 55.0, 45.0, 1.0),
        ],
        schema=["canal", "ticket_medio", "dias_inativo", "label"],
    )

    # 1A) Quebre: passar coluna escalar direto ao LogisticRegression sem VectorAssembler
    erro_sem_vetor = ""
    try:
        LogisticRegression(featuresCol="ticket_medio", labelCol="label").fit(df_treino_toy)
    except Exception as exc:
        erro_sem_vetor = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    # 1B) Quebre: StringIndexer(handleInvalid='error') com categoria inédita na inferencia
    erro_categoria_inedita = ""
    try:
        modelo_idx = StringIndexer(inputCol="canal", outputCol="canal_idx", handleInvalid="error").fit(
            df_treino_toy
        )
        df_novo = spark.createDataFrame([("NOVO_CANAL", 90.0, 15.0, 0.0)], schema=df_treino_toy.schema)
        modelo_idx.transform(df_novo).collect()
    except Exception as exc:
        linhas_erro = [ln.strip() for ln in str(exc).splitlines() if "Unseen label" in ln]
        detalhe = linhas_erro[0] if linhas_erro else str(exc).splitlines()[0]
        erro_categoria_inedita = f"{type(exc).__name__}: {detalhe}"

    # 1C) Quebre: operar entre dois DataFrames pyspark.pandas com ops_on_diff_frames=False
    erro_diff_frames = ""
    try:
        with ps.option_context("compute.ops_on_diff_frames", False):
            ps_a = ps.DataFrame({"x": [10, 20]})
            ps_b = ps.DataFrame({"y": [1, 2]})
            _ = ps_a["x"] + ps_b["y"]
    except Exception as exc:
        erro_diff_frames = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    # 2) Desconfie da IA: ajustar StandardScaler ANTES do randomSplit causa data leakage!
    # Treino tem medias [120, 140] e teste traz outlier [1000]: se escalarmos antes do split,
    # a media do StandardScaler vaza informacao futura de teste para dentro do treino.
    df_com_outlier = spark.createDataFrame(
        [
            (0, 120.0, 0.0),
            (1, 140.0, 0.0),
            (2, 60.0, 1.0),
            (3, 55.0, 1.0),
            (4, 1000.0, 0.0),  # cliente pertencente apenas ao lote futuro de teste
        ],
        schema=["id", "ticket_medio", "label"],
    )
    treino = df_com_outlier.filter("id < 4")
    teste = df_com_outlier.filter("id = 4")

    assembler = VectorAssembler(inputCols=["ticket_medio"], outputCol="feat_raw")
    # Versao IA com data leakage: ajusta scaler no conjunto inteiro antes de separar treino/teste
    df_completo_vec = assembler.transform(df_com_outlier)
    scaler_vazado = StandardScaler(inputCol="feat_raw", outputCol="features", withMean=True, withStd=True).fit(
        df_completo_vec
    )
    media_com_leakage = round(float(scaler_vazado.mean[0]), 2)

    # Versao auditada: Pipeline aplica fit() exclusivamente no treino
    pipe = Pipeline(
        stages=[
            assembler,
            StandardScaler(inputCol="feat_raw", outputCol="features", withMean=True, withStd=True),
            LogisticRegression(featuresCol="features", labelCol="label", maxIter=10),
        ]
    )
    modelo_auditado = pipe.fit(treino)
    media_sem_leakage = round(float(modelo_auditado.stages[1].mean[0]), 2)
    preds_teste = modelo_auditado.transform(teste).select("id", "prediction").collect()

    return {
        "erro_sem_vetor": erro_sem_vetor,
        "erro_categoria_inedita": erro_categoria_inedita,
        "erro_diff_frames": erro_diff_frames,
        "media_ia_com_leakage": media_com_leakage,
        "media_auditada_so_treino": media_sem_leakage,
        "houve_vazamento_na_ia": media_com_leakage != media_sem_leakage,
        "predicao_teste_auditada": float(preds_teste[0]["prediction"]),
    }


def main() -> None:
    spark = criar_sessao("cap18_ex05_quebre_ia", master="local[2]", particoes_shuffle=2)
    try:
        res = executar_quebras_e_ia(spark)
        print("1) Quebre de proposito:")
        print(f"   Sem VectorAssembler       -> {res['erro_sem_vetor']}")
        print(f"   Categoria inedita (error) -> {res['erro_categoria_inedita']}")
        print(f"   ops_on_diff_frames=False  -> {res['erro_diff_frames']}")
        print("2) Desconfie da IA (StandardScaler antes do split = data leakage):")
        print(f"   IA (fit no DataFrame todo) -> media={res['media_ia_com_leakage']} (vazou outlier do teste={res['houve_vazamento_na_ia']})")
        print(f"   Auditada (Pipeline fit)    -> media={res['media_auditada_so_treino']} | predicao={res['predicao_teste_auditada']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
