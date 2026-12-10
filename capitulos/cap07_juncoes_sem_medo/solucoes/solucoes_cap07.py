"""Solucoes comentadas dos exercicios do Capitulo 7."""

from pyspark.sql import DataFrame, Window, functions as F


def listar_vendas_sem_cadastro(df_vendas: DataFrame, df_clientes: DataFrame) -> DataFrame:
    """(Verde) left_anti retorna registros da esquerda sem par na direita."""
    return df_vendas.join(df_clientes, on="id_cliente", how="left_anti").orderBy("id_venda")


def enriquecer_vendas_seguro(df_vendas: DataFrame, df_clientes_hist: DataFrame) -> DataFrame:
    """(Amarelo) Garante cardinalidade N:1 deduplicando a dimensao antes do join."""
    janela = Window.partitionBy("id_cliente").orderBy(F.desc("data_atualizacao"))
    df_dim_unica = (
        df_clientes_hist.withColumn("rn", F.row_number().over(janela))
        .filter(F.col("rn") == 1)
        .select("id_cliente", "uf")
    )
    return (
        df_vendas.join(df_dim_unica, on="id_cliente", how="left")
        .select("id_venda", "id_cliente", "valor", "uf")
        .orderBy("id_venda")
    )


def juntar_clientes_ativos_preservando_vendas(
    df_vendas: DataFrame, df_clientes: DataFrame
) -> dict[str, object]:
    """(Vermelho) Filtra apenas os ativos na direita antes do left join."""
    df_ativos = df_clientes.filter(F.col("ativo") == True).select(
        "id_cliente", "categoria_vip"
    ).dropDuplicates(["id_cliente"])
    df_res = (
        df_vendas.join(df_ativos, on="id_cliente", how="left")
        .select("id_venda", "valor", "categoria_vip")
        .orderBy("id_venda")
    )
    soma = float(df_res.agg(F.sum("valor")).collect()[0][0] or 0.0)
    return {"df_resultado": df_res, "soma_total": round(soma, 2)}
