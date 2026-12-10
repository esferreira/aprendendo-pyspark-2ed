"""Solucoes comentadas dos exercicios do Capitulo 8."""

from pyspark.sql import DataFrame, SparkSession, functions as F

from aprendendo_pyspark.diagnostico import normalizar_plano, plano_fisico


def filtrar_pedidos_sql_seguro(
    spark: SparkSession, df_pedidos: DataFrame, nome_regiao: str
) -> DataFrame:
    """(Verde) Usa args={} para tratar entrada literalmente."""
    df_pedidos.createOrReplaceTempView("vw_pedidos_cap08_aq")
    return spark.sql(
        """
        SELECT id_pedido, ROUND(quantidade * preco_unitario, 2) AS valor_total
        FROM vw_pedidos_cap08_aq
        WHERE regiao = :regiao AND status = 'entregue'
        ORDER BY id_pedido
        """,
        args={"regiao": nome_regiao},
    )


def resumir_com_pipe_sql(spark: SparkSession, df_pedidos: DataFrame) -> DataFrame:
    """(Amarelo) Pipeline SQL sequencial do Spark 4 com |>."""
    df_pedidos.createOrReplaceTempView("vw_pedidos_cap08_pipe")
    return spark.sql(
        """
        FROM vw_pedidos_cap08_pipe
        |> WHERE status = 'entregue'
        |> AGGREGATE COUNT(*) AS qtd_entregues GROUP BY regiao
        |> ORDER BY regiao
        """
    )


def provar_equivalencia_sql_df(
    spark: SparkSession, df_pedidos: DataFrame
) -> dict[str, object]:
    """(Vermelho) Mostra que Catalyst gera plano fisico identico."""
    df_pedidos.createOrReplaceTempView("vw_pedidos_cap08_eq")

    df_api = (
        df_pedidos.filter(F.col("status") == "entregue")
        .groupBy("categoria")
        .agg(F.round(F.sum(F.col("quantidade") * F.col("preco_unitario")), 2).alias("faturamento"))
        .orderBy("categoria")
    )
    df_sql = spark.sql(
        """
        SELECT categoria, ROUND(SUM(quantidade * preco_unitario), 2) AS faturamento
        FROM vw_pedidos_cap08_eq
        WHERE status = 'entregue'
        GROUP BY categoria
        ORDER BY categoria
        """
    )
    return {
        "planos_iguais": normalizar_plano(plano_fisico(df_api, modo="simple"))
        == normalizar_plano(plano_fisico(df_sql, modo="simple")),
        "df_resultado": df_sql,
    }
