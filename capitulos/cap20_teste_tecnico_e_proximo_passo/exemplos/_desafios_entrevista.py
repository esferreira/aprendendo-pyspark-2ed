"""Geradores deterministicos e funcoes puras dos desafios tecnicos do Capitulo 20."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType


def gerar_vendas_ranking(spark: SparkSession) -> DataFrame:
    """Gera vendas com empates exatos, valor nulo e preco negativo para desafio Top-N."""
    schema = StructType(
        [
            StructField("categoria", StringType(), False),
            StructField("produto", StringType(), False),
            StructField("receita_str", StringType(), True),
        ]
    )
    dados = [
        ("Eletronicos", "Monitor 27", "2400.00"),
        ("Eletronicos", "Teclado Mec", "1200.00"),
        ("Eletronicos", "Mouse Pro", "1200.00"),   # empate exato no 2o lugar!
        ("Eletronicos", "Cabo HDMI", "90.00"),
        ("Eletronicos", "Item Nulo", None),         # borda: nulo deve ser filtrado antes
        ("Livros", "Spark Avancado", "180.00"),
        ("Livros", "SQL Pratico", "140.00"),
        ("Livros", "PySpark Guia", "110.00"),
        ("Livros", "Estorno Neg", "-30.00"),        # borda: negativo descartado
    ]
    return spark.createDataFrame(dados, schema=schema)


def gerar_pedidos_e_promocoes(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    """Gera pedidos e dimensao de promocoes com duplicidade e chaves NULL (armadilha de join)."""
    df_pedidos = spark.createDataFrame(
        [
            ("P1", "SKU-A", 2, "100.00"),
            ("P2", "SKU-B", 1, "200.00"),
            ("P3", None, 1, "50.00"),  # chave nula no pedido
        ],
        schema=["id_pedido", "id_produto", "qtd", "preco_str"],
    ).withColumn("preco", F.col("preco_str").cast(DecimalType(10, 2))).drop("preco_str")

    df_promos = spark.createDataFrame(
        [
            ("SKU-A", "PROMO_10", 0.10),
            ("SKU-A", "PROMO_15", 0.15),  # mesma SKU repetida -> causaria explosao 2x em join direto!
            ("SKU-C", "PROMO_05", 0.05),
            (None, "PROMO_ORFA", 0.50),   # chave nula na dimensao
        ],
        schema=["id_produto", "codigo_promo", "desconto"],
    )
    return df_pedidos, df_promos


def gerar_cliques_sessao(spark: SparkSession) -> DataFrame:
    """Gera cliques de dois usuarios intercalados com fronteiras exatas de 30 min e 31 min."""
    dados = [
        # U1: 10:00 -> 10:30 (30 min: mesma sessao 1!) -> 11:01 (31 min apos 10:30: nova sessao 2!)
        ("U1", "2026-06-15 10:00:00"),
        ("U1", "2026-06-15 10:30:00"),
        ("U1", "2026-06-15 11:01:00"),
        # U2: clique intercalado as 10:45 (nunca pode se misturar com U1!) -> unico clique -> 1 sessao
        ("U2", "2026-06-15 10:45:00"),
    ]
    return spark.createDataFrame(dados, schema=["id_usuario", "ts_str"]).withColumn(
        "ts_clique", F.to_timestamp("ts_str")
    ).drop("ts_str")


def sessionizar_cliques(df_cliques: DataFrame, limite_minutos: int = 30) -> DataFrame:
    """Atribui sessao_id sequencial por id_usuario quebrando somente quando lacuna > limite_minutos."""
    janela = Window.partitionBy("id_usuario").orderBy("ts_clique")
    return (
        df_cliques.withColumn("ts_anterior", F.lag("ts_clique").over(janela))
        .withColumn(
            "lacuna_min",
            F.when(
                F.col("ts_anterior").isNull(),
                F.lit(0.0),
            ).otherwise(
                (F.unix_timestamp("ts_clique") - F.unix_timestamp("ts_anterior")) / F.lit(60.0)
            ),
        )
        .withColumn(
            "nova_sessao",
            F.when(F.col("ts_anterior").isNull() | (F.col("lacuna_min") > F.lit(float(limite_minutos))), F.lit(1))
            .otherwise(F.lit(0)),
        )
        .withColumn("sessao_id", F.sum("nova_sessao").over(janela))
        .drop("ts_anterior", "nova_sessao")
    )
