"""Solucoes oficiais do Capitulo 20 — O teste tecnico e o proximo passo."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F


def top_n_por_categoria_com_empate(df_vendas: DataFrame, n: int = 2) -> DataFrame:
    """[VERDE] Limpa nulos/negativos e retorna Top-N por categoria preservando empates com dense_rank()."""
    df_limpo = (
        df_vendas.withColumn("receita", F.expr("try_cast(receita_str AS DECIMAL(10, 2))"))
        .filter(F.col("receita").isNotNull() & (F.col("receita") > F.lit(0)))
    )
    janela = Window.partitionBy("categoria").orderBy(F.col("receita").desc_nulls_last())
    return (
        df_limpo.withColumn("posicao", F.dense_rank().over(janela))
        .filter(F.col("posicao") <= F.lit(n))
        .select("categoria", "produto", "receita", "posicao")
        .orderBy("categoria", "posicao", "produto")
    )


def enriquecer_sem_explosao_de_join(df_pedidos: DataFrame, df_promos: DataFrame) -> DataFrame:
    """[AMARELO] Pre-agrega promocoes sem chave nula, faz left broadcast join e calcula valor_liquido."""
    df_promos_unica = (
        df_promos.filter(F.col("id_produto").isNotNull())
        .groupBy("id_produto")
        .agg(F.max("desconto").alias("maior_desconto"))
    )
    return (
        df_pedidos.join(F.broadcast(df_promos_unica), on="id_produto", how="left")
        .withColumn("maior_desconto", F.coalesce(F.col("maior_desconto"), F.lit(0.0)))
        .withColumn(
            "valor_liquido",
            F.round(F.col("qtd") * F.col("preco") * (F.lit(1.0) - F.col("maior_desconto")), 2),
        )
        .orderBy("id_pedido")
    )


def construir_sessoes_de_usuario(df_cliques: DataFrame, limite_minutos: int = 30) -> DataFrame:
    """[VERMELHO] Agrupa cliques em sessoes por id_usuario quebrando somente para lacunas > limite_minutos."""
    janela = Window.partitionBy("id_usuario").orderBy("ts_clique")
    df_sessoes = (
        df_cliques.withColumn("ts_anterior", F.lag("ts_clique").over(janela))
        .withColumn(
            "lacuna_min",
            F.when(F.col("ts_anterior").isNull(), F.lit(0.0)).otherwise(
                (F.unix_timestamp("ts_clique") - F.unix_timestamp("ts_anterior")) / F.lit(60.0)
            ),
        )
        .withColumn(
            "nova_sessao",
            F.when(F.col("ts_anterior").isNull() | (F.col("lacuna_min") > F.lit(float(limite_minutos))), F.lit(1))
            .otherwise(F.lit(0)),
        )
        .withColumn("sessao_id", F.sum("nova_sessao").over(janela))
    )
    return (
        df_sessoes.groupBy("id_usuario", "sessao_id")
        .agg(
            F.count("*").alias("qtd_cliques"),
            F.min("ts_clique").alias("inicio_sessao"),
            F.max("ts_clique").alias("fim_sessao"),
        )
        .orderBy("id_usuario", "sessao_id")
    )
