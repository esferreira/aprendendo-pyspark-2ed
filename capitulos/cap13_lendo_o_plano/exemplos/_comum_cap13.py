"""Helpers compartilhados para captura de planos de execucao e dados CVM no Cap. 13."""

from __future__ import annotations

import contextlib
import io
from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import DataFrame, SparkSession

from capitulos.cap11_formatos_e_fontes.exemplos.ex01_formatos_csv_json_parquet_orc import (
    carregar_cvm_ou_amostra,
)


def capturar_plano(df: DataFrame, mode: str = "formatted") -> str:
    """Retorna a representacao textual do plano de execucao sem imprimir no stdout."""
    spark = df.sparkSession
    jvm = spark._jvm
    if jvm is not None:
        try:
            explain_mode = jvm.org.apache.spark.sql.execution.ExplainMode.fromString(mode)
            return str(df._jdf.queryExecution().explainString(explain_mode))
        except Exception:
            pass

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode=mode)
    return buf.getvalue()


def capturar_plano_executado(df: DataFrame) -> str:
    """Retorna o executedPlan() apos uma acao (mostra isFinalPlan=true quando AQE atua)."""
    return str(df._jdf.queryExecution().executedPlan().toString())


def carregar_cvm_cap13(spark: SparkSession, caminho_csv: Path | str | None = None) -> DataFrame:
    """Carrega dados reais da CVM (ou amostra sintetica) com colunas-chave do Cap. 13."""
    return carregar_cvm_ou_amostra(spark, caminho_csv)
