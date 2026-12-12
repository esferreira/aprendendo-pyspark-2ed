"""Solucoes oficiais do Capitulo 19 — Projeto integrador arquitetura medalhao."""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.types import DecimalType, StringType
from pyspark.testing import assertSchemaEqual

from capitulos.cap19_projeto_medalhao.exemplos._medalhao_core import (
    ConfigMedalhao,
    SCHEMA_OURO,
    SCHEMA_PRATA,
    agregar_ouro_faturamento,
    ingerir_bronze,
    reconciliar_e_registrar_lote,
)


def deduplicar_pedidos_mais_recentes(df_bronze: DataFrame) -> DataFrame:
    """[VERDE] Mantem exatamente o evento mais recente por id_pedido usando Window deterministica."""
    janela = Window.partitionBy("id_pedido").orderBy(F.desc("ts_atualizacao"), F.desc("id_evento"))
    return (
        df_bronze.withColumn("_ordem", F.row_number().over(janela))
        .filter(F.col("_ordem") == F.lit(1))
        .drop("_ordem")
    )


def separar_prata_e_quarentena(
    df_dedup: DataFrame,
    df_clientes: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """[AMARELO] Tipa dinheiro em Decimal(18,2) com try_cast, enriquece via broadcast left join e roteia invalidos."""
    tipado = (
        df_dedup.withColumn("categoria", F.initcap(F.trim(F.col("categoria_raw"))))
        .withColumn("uf", F.upper(F.trim(F.col("uf_raw"))))
        .withColumn("qtd", F.expr("try_cast(qtd_str AS INT)"))
        .withColumn("valor_unit", F.expr("try_cast(valor_unit_str AS DECIMAL(18, 2))"))
    )
    enriquecido = tipado.join(F.broadcast(df_clientes), on="id_cliente", how="left")
    motivo = (
        F.when(F.col("valor_unit").isNull() | (F.col("valor_unit") <= F.lit(0)), F.lit("VALOR_INVALIDO"))
        .when(F.col("qtd").isNull() | (F.col("qtd") <= F.lit(0)), F.lit("QTD_INVALIDA"))
        .when(F.col("regiao").isNull(), F.lit("CLIENTE_INEXISTENTE"))
        .otherwise(F.lit(None).cast(StringType()))
    )
    classificado = enriquecido.withColumn("motivo_rejeicao", motivo)

    df_quarentena = classificado.filter(F.col("motivo_rejeicao").isNotNull()).select(
        "id_pedido",
        "id_evento",
        "id_cliente",
        "categoria_raw",
        "qtd_str",
        "valor_unit_str",
        "ano_mes",
        "_lote_id",
        "motivo_rejeicao",
    )
    df_prata = (
        classificado.filter(F.col("motivo_rejeicao").isNull())
        .withColumn("valor_total", (F.col("qtd") * F.col("valor_unit")).cast(DecimalType(18, 2)))
        .select(
            "id_pedido",
            "id_evento",
            "id_cliente",
            "categoria",
            "uf",
            "regiao",
            "segmento",
            "qtd",
            "valor_unit",
            "valor_total",
            "ano_mes",
            "ts_atualizacao",
            "_lote_id",
        )
    )
    return df_prata, df_quarentena


def executar_medalhao_ponta_a_ponta(
    df_raw: DataFrame,
    df_clientes: DataFrame,
    cfg: ConfigMedalhao,
    logger: logging.Logger,
) -> dict[str, object]:
    """[VERMELHO] Orquestra Bronze -> Prata/Quarentena -> Ouro com assertSchemaEqual e bloqueio por qualidade."""
    df_bronze = ingerir_bronze(df_raw, lote_id=cfg.lote_id, origem=cfg.origem).cache()
    try:
        n_bronze = int(df_bronze.count())
        df_dedup = deduplicar_pedidos_mais_recentes(df_bronze).cache()
        try:
            n_dedup = int(df_dedup.count())
            df_prata, df_quarentena = separar_prata_e_quarentena(df_dedup, df_clientes)
            assertSchemaEqual(df_prata.schema, SCHEMA_PRATA, ignoreNullable=True)
            df_prata = df_prata.cache()
            try:
                n_prata = int(df_prata.count())
                n_quarentena = int(df_quarentena.count())
                rec = reconciliar_e_registrar_lote(n_bronze, n_dedup, n_prata, n_quarentena, cfg, logger)
                df_ouro = agregar_ouro_faturamento(df_prata)
                assertSchemaEqual(df_ouro.schema, SCHEMA_OURO, ignoreNullable=True)
            finally:
                df_prata.unpersist()
        finally:
            df_dedup.unpersist()
    finally:
        df_bronze.unpersist()

    return {
        "df_prata": df_prata,
        "df_quarentena": df_quarentena,
        "df_ouro": df_ouro,
        "reconciliacao": rec,
    }
