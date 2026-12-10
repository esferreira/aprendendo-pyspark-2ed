"""Solucoes comentadas dos exercicios do Capitulo 6."""

from pyspark.sql import DataFrame, Window, functions as F


def resumir_vendas_por_regiao(df_pedidos: DataFrame) -> DataFrame:
    """(Verde) Agregacao multipla em uma passada logica."""
    return (
        df_pedidos.filter(F.col("status") == "entregue")
        .groupBy("regiao")
        .agg(
            F.count("*").alias("qtd_pedidos"),
            F.round(F.sum(F.col("quantidade") * F.col("preco_unitario")), 2).alias("faturamento"),
        )
        .orderBy("regiao")
    )


def ultimo_pedido_com_variacao(df_historico: DataFrame) -> DataFrame:
    """(Amarelo) Calcula lag em ordem cronologica e filtra o ultimo registro por row_number."""
    j_asc = Window.partitionBy("id_cliente").orderBy("data_pedido")
    j_desc = Window.partitionBy("id_cliente").orderBy(F.desc("data_pedido"))

    df_com_lag = df_historico.withColumns(
        {
            "valor_anterior": F.lag("valor", 1).over(j_asc),
            "rn": F.row_number().over(j_desc),
        }
    )
    return (
        df_com_lag.filter(F.col("rn") == 1)
        .select(
            "id_cliente",
            "data_pedido",
            "valor",
            "valor_anterior",
            F.round(F.col("valor") - F.col("valor_anterior"), 2).alias("diferenca_anterior"),
        )
        .orderBy("id_cliente")
    )


def calcular_media_movel_3(df_cotas: DataFrame) -> DataFrame:
    """(Vermelho) Janela fisica por cnpj com rowsBetween(-2, 0)."""
    janela = Window.partitionBy("cnpj").orderBy("data").rowsBetween(-2, 0)
    return df_cotas.withColumn(
        "media_movel_3",
        F.round(F.avg("patrimonio").over(janela), 2),
    )
