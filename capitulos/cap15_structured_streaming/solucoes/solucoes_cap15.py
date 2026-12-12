"""Solucoes oficiais (gabarito) dos exercicios do Capitulo 15."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from capitulos.cap15_structured_streaming.exemplos._comum_cap15 import (
    SCHEMA_PEDIDOS,
    resumir_progressos,
)


def ingerir_incremental_available_now(
    spark: SparkSession,
    pasta_entrada: Path,
    pasta_saida: Path,
    pasta_checkpoint: Path,
) -> dict[str, object]:
    """(Verde) Processa JSON incrementalmente com availableNow=True e checkpoint."""
    df_stream = (
        spark.readStream.schema(SCHEMA_PEDIDOS)
        .json(str(pasta_entrada))
        .withColumn("valor_liquido", F.round(F.col("valor") * 0.9, 2))
    )
    q = (
        df_stream.writeStream.format("parquet")
        .option("checkpointLocation", str(pasta_checkpoint))
        .trigger(availableNow=True)
        .outputMode("append")
        .start(str(pasta_saida))
    )
    q.awaitTermination()
    input_rows = sum(int(p.get("numInputRows", 0) or 0) for p in q.recentProgress)
    total_destino = spark.read.parquet(str(pasta_saida)).count()
    return {
        "input_rows": int(input_rows),
        "total_destino": int(total_destino),
        "ativa": bool(q.isActive),
    }


def agregar_janelas_com_watermark(
    spark: SparkSession,
    pasta_entrada: Path,
    pasta_saida: Path,
    pasta_checkpoint: Path,
) -> dict[str, object]:
    """(Amarelo) Agrega janelas de 10 minutos com watermark de 10 minutos em modo append."""
    df_stream = (
        spark.readStream.schema(SCHEMA_PEDIDOS)
        .option("maxFilesPerTrigger", 1)
        .json(str(pasta_entrada))
    )
    df_agg = (
        df_stream.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "10 minutes"), "categoria")
        .agg(
            F.count("*").alias("qtd_pedidos"),
            F.round(F.sum("valor"), 2).alias("receita"),
        )
        .select(
            F.col("window.start").alias("inicio_janela"),
            F.col("window.end").alias("fim_janela"),
            "categoria",
            "qtd_pedidos",
            "receita",
        )
    )
    q = (
        df_agg.writeStream.format("parquet")
        .option("checkpointLocation", str(pasta_checkpoint))
        .trigger(availableNow=True)
        .outputMode("append")
        .start(str(pasta_saida))
    )
    q.awaitTermination()
    resumo = resumir_progressos(list(q.recentProgress))
    descartados = sum(int(p["numRowsDroppedByWatermark"]) for p in resumo)
    df_lido = spark.read.parquet(str(pasta_saida)).orderBy("inicio_janela", "categoria")
    return {
        "df": df_lido,
        "linhas": df_lido.collect(),
        "descartados": int(descartados),
    }


def deduplicar_e_persistir_stream(
    spark: SparkSession,
    pasta_entrada: Path,
    pasta_saida: Path,
    pasta_checkpoint: Path,
) -> dict[str, object]:
    """(Vermelho) Remove duplicatas com dropDuplicatesWithinWatermark e grava Parquet."""
    df_dedup = (
        spark.readStream.schema(SCHEMA_PEDIDOS)
        .json(str(pasta_entrada))
        .withWatermark("event_time", "15 minutes")
        .dropDuplicatesWithinWatermark(["id_pedido"])
    )
    q = (
        df_dedup.writeStream.format("parquet")
        .option("checkpointLocation", str(pasta_checkpoint))
        .trigger(availableNow=True)
        .outputMode("append")
        .start(str(pasta_saida))
    )
    q.awaitTermination()
    df_lido = spark.read.parquet(str(pasta_saida))
    ids = sorted(r["id_pedido"] for r in df_lido.select("id_pedido").collect())
    return {
        "total": int(df_lido.count()),
        "ids": ids,
    }
