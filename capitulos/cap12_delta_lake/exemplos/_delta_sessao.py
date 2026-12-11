"""Sessao Spark configurada para Delta Lake 4.4.1 + Spark 4.2.0 no conteiner dedicado."""

from __future__ import annotations

import os
from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from capitulos.cap11_formatos_e_fontes.exemplos.ex01_formatos_csv_json_parquet_orc import (
    carregar_cvm_ou_amostra,
)


def criar_sessao_delta(
    nome_app: str = "aprendendo_pyspark_delta",
    *,
    master: str = "local[2]",
    particoes_shuffle: int = 4,
    memoria_driver: str = "512m",
    extra_configs: dict[str, str] | None = None,
) -> SparkSession:
    """Cria SparkSession com extensoes SQL e catalogo Delta Lake habilitados."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName(nome_app)
        .master(master)
        .config("spark.sql.shuffle.partitions", str(particoes_shuffle))
        .config("spark.driver.memory", memoria_driver)
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
    )
    for chave, valor in (extra_configs or {}).items():
        builder = builder.config(chave, valor)

    sessao = configure_spark_with_delta_pip(builder).getOrCreate()
    sessao.sparkContext.setLogLevel("WARN")
    return sessao


def carregar_cvm_delta(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
) -> DataFrame:
    """Carrega dados reais da CVM (ou fallback sintetico) selecionando colunas-chave."""
    df = carregar_cvm_ou_amostra(spark, caminho_csv)
    return df.select(
        "CNPJ_FUNDO_CLASSE",
        "DT_COMPTC",
        "VL_TOTAL",
        "VL_QUOTA",
        "VL_PATRIM_LIQ",
        "CAPTC_DIA",
        "RESG_DIA",
        "NR_COTST",
    )


def extrair_recorte_datas(
    df: DataFrame,
    datas: list[str] | None = None,
    limite_cnpjs: int = 200,
) -> tuple[DataFrame, list[str]]:
    """Extrai um recorte deterministico da CVM por datas e limite de CNPJs."""
    if datas is None:
        datas_raw = [
            str(r["DT_COMPTC"])
            for r in df.select("DT_COMPTC")
            .distinct()
            .orderBy("DT_COMPTC")
            .limit(4)
            .collect()
        ]
        # Remove eventuais datas quase vazias de feriado apenas quando ha outras disponiveis
        if len(datas_raw) >= 3:
            datas_alvo = [d for d in datas_raw if d != "2026-11-02"][:2]
            if not datas_alvo:
                datas_alvo = datas_raw[:2]
        else:
            datas_alvo = datas_raw
    else:
        datas_alvo = datas

    cnpjs = [
        r["CNPJ_FUNDO_CLASSE"]
        for r in df.filter(F.col("DT_COMPTC") == F.lit(datas_alvo[0]).cast("date"))
        .select("CNPJ_FUNDO_CLASSE")
        .distinct()
        .orderBy("CNPJ_FUNDO_CLASSE")
        .limit(limite_cnpjs)
        .collect()
    ]
    filtrado = df.filter(
        F.col("DT_COMPTC").isin(datas_alvo) & F.col("CNPJ_FUNDO_CLASSE").isin(cnpjs)
    )
    return filtrado, datas_alvo
