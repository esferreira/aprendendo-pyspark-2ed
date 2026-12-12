"""Modulo de transformacoes puras, configuracao e logging estruturado do Cap. 17."""

from __future__ import annotations

from dataclasses import dataclass
import json
import logging
import os
from pathlib import Path
import sys
from typing import Mapping

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

SCHEMA_EVENTOS_PRODUCAO = StructType(
    [
        StructField("id_pedido", StringType(), False),
        StructField("uf", StringType(), False),
        StructField("categoria", StringType(), False),
        StructField("valor", DoubleType(), False),
        StructField("status", StringType(), False),
    ]
)


@dataclass(frozen=True)
class ConfigPipeline:
    """Parametros de execucao desacoplados da regra de negocio."""

    ambiente: str = "dev"
    taxa_imposto: float = 0.10
    valor_minimo: float = 0.0
    max_rows_plot: int = 1000
    nivel_log: str = "INFO"


def carregar_config_ambiente(env: Mapping[str, str] | None = None) -> ConfigPipeline:
    """Carrega configuracao tipada a partir de variaveis de ambiente (padrao: dev)."""
    fonte = env if env is not None else os.environ
    ambiente = str(fonte.get("PIPELINE_AMBIENTE", "dev")).strip().lower()
    if ambiente not in {"dev", "prod"}:
        raise ValueError(f"Ambiente invalido (esperado 'dev' ou 'prod'): {ambiente!r}")

    if ambiente == "prod":
        padrao_taxa, padrao_min, padrao_plot = 0.12, 10.0, 500
    else:
        padrao_taxa, padrao_min, padrao_plot = 0.10, 0.0, 1000

    taxa = float(fonte.get("PIPELINE_TAXA_IMPOSTO", padrao_taxa))
    val_min = float(fonte.get("PIPELINE_VALOR_MINIMO", padrao_min))
    max_plot = int(fonte.get("PIPELINE_MAX_ROWS_PLOT", padrao_plot))
    nivel = str(fonte.get("PIPELINE_LOG_LEVEL", "INFO")).upper()
    return ConfigPipeline(
        ambiente=ambiente,
        taxa_imposto=taxa,
        valor_minimo=val_min,
        max_rows_plot=max_plot,
        nivel_log=nivel,
    )


def gerar_eventos_producao(spark: SparkSession) -> DataFrame:
    """Cria lote deterministico de pedidos simulando entrada em producao."""
    registros = [
        ("PR-01", " sp ", " Eletronicos ", 500.0, "PAGO"),
        ("PR-02", "rj", "Livros", 80.0, "PAGO"),
        ("PR-03", "SP", "Livros", 120.0, "PAGO"),
        ("PR-04", "mg", "Moveis", 1000.0, "PAGO"),
        ("PR-05", "sp", "Eletronicos", 5.0, "PAGO"),
        ("PR-06", "BA", "Eletronicos", 999.0, "CANCELADO"),
        ("PR-07", "pr", "Moveis", 250.0, "PAGO"),
    ]
    return spark.createDataFrame(registros, schema=SCHEMA_EVENTOS_PRODUCAO)


def limpar_pedidos_validos(df: DataFrame, valor_minimo: float = 0.0) -> DataFrame:
    """Transformacao pura: mantem pedidos pagos acima do piso e padroniza texto."""
    return (
        df.filter(
            (F.col("status") == F.lit("PAGO"))
            & (F.col("valor") >= F.lit(float(valor_minimo)))
        )
        .withColumn("uf", F.upper(F.trim(F.col("uf"))))
        .withColumn("categoria", F.trim(F.col("categoria")))
    )


def calcular_receita_por_categoria(
    df_limpo: DataFrame,
    taxa_imposto: float = 0.10,
) -> DataFrame:
    """Transformacao pura: calcula valor liquido e agrega receita por categoria."""
    fator = F.lit(1.0 - float(taxa_imposto))
    return (
        df_limpo.withColumn("valor_liquido", F.round(F.col("valor") * fator, 2))
        .groupBy("categoria")
        .agg(
            F.count("*").alias("qtd_pedidos"),
            F.round(F.sum("valor_liquido"), 2).alias("receita_liquida"),
        )
        .orderBy("categoria")
    )


def registrar_evento_json(logger: logging.Logger, evento: str, **campos: object) -> str:
    """Emite linha estruturada em JSON via biblioteca padrao `logging`."""
    payload = json.dumps({"evento": evento, **campos}, ensure_ascii=False, sort_keys=True)
    logger.info(payload)
    return payload
