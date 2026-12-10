"""Solucoes comentadas dos exercicios do Capitulo 4."""

from pathlib import Path
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T


def ler_pedidos_com_schema(spark: SparkSession, caminho_csv: Path | str) -> DataFrame:
    """(Verde) Declara schema explicito evitando inferencia custosa de tipos."""
    esquema = T.StructType(
        [
            T.StructField("id_pedido", T.StringType(), False),
            T.StructField("data_pedido", T.DateType(), True),
            T.StructField("id_cliente", T.StringType(), True),
            T.StructField("regiao", T.StringType(), True),
            T.StructField("categoria", T.StringType(), True),
            T.StructField("quantidade", T.IntegerType(), True),
            T.StructField("preco_unitario", T.DoubleType(), True),
            T.StructField("status", T.StringType(), True),
        ]
    )
    return spark.read.option("header", True).schema(esquema).csv(str(caminho_csv))


def limpar_ceps_e_valores(df_bruto: DataFrame) -> DataFrame:
    """(Amarelo) Preserva NULL em valor e normaliza apenas categoria e cep."""
    df_cat = df_bruto.withColumn(
        "categoria",
        F.when(F.trim(F.col("categoria")).isin("", "N/A"), F.lit(None)).otherwise(
            F.col("categoria")
        ),
    ).na.fill({"categoria": "Nao informado"})

    return df_cat.withColumn(
        "cep",
        F.when(F.col("cep").isNotNull(), F.lpad(F.trim(F.col("cep")), 8, "0")).otherwise(
            F.lit(None)
        ),
    )


def separar_validos_e_corrompidos(
    spark: SparkSession, caminho_csv: Path | str, esquema_com_corrupt: T.StructType
) -> dict[str, int]:
    """(Vermelho) Faz cache do CSV em modo PERMISSIVE antes de agregar _corrupt_record."""
    df = (
        spark.read.option("header", True)
        .option("sep", ";")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(esquema_com_corrupt)
        .csv(str(caminho_csv))
        .cache()
    )
    try:
        linha = df.agg(
            F.sum(F.when(F.col("_corrupt_record").isNull(), 1).otherwise(0)).alias("validos"),
            F.sum(F.when(F.col("_corrupt_record").isNotNull(), 1).otherwise(0)).alias("corrompidos"),
        ).collect()[0]

        return {
            "qtd_validos": int(linha["validos"] or 0),
            "qtd_corrompidos": int(linha["corrompidos"] or 0),
        }
    finally:
        df.unpersist()
