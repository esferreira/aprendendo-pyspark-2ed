"""Solucoes comentadas dos exercicios do Capitulo 5."""

from pyspark.sql import DataFrame, functions as F


def calcular_desconto_e_classe(df_itens: DataFrame) -> DataFrame:
    """(Verde) Usa withColumns unico evitando projecoes aninhadas."""
    expr_bruto = F.round(F.col("quantidade") * F.col("preco_unitario"), 2)
    return df_itens.withColumns(
        {
            "total_bruto": expr_bruto,
            "categoria_valor": F.when(expr_bruto >= 500.0, "Premium").otherwise("Padrao"),
        }
    )


def ticket_medio_seguro(df_vendas: DataFrame) -> DataFrame:
    """(Amarelo) Mantem ANSI ativo e usa try_divide para tolerar denominador zero."""
    return df_vendas.withColumns(
        {
            "ticket_medio": F.round(F.try_divide(F.col("receita"), F.col("qtd_vendas")), 2),
            "sem_vendas": F.col("qtd_vendas") == 0,
        }
    )


def converter_e_auditar_inteiros(df_entrada: DataFrame) -> dict[str, int]:
    """(Vermelho) try_cast retorna NULL em texto invalido e em overflow de INT."""
    df_conv = df_entrada.withColumn("codigo_int", F.expr("try_cast(codigo_num AS INT)"))
    linha = df_conv.agg(
        F.sum(F.when(F.col("codigo_int").isNotNull(), 1).otherwise(0)).alias("validos"),
        F.sum(
            F.when(
                F.col("codigo_int").isNull() & F.col("codigo_num").isNotNull(), 1
            ).otherwise(0)
        ).alias("descartados"),
    ).collect()[0]

    return {
        "convertidos_validos": int(linha["validos"] or 0),
        "descartados": int(linha["descartados"] or 0),
    }
