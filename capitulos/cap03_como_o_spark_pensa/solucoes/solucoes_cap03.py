"""Solucoes comentadas dos exercicios do Capitulo 3.

Cada funcao traz o 'porque' das decisoes arquiteturais alem do codigo em si.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from aprendendo_pyspark.diagnostico import plano_fisico


def filtrar_pedidos_entregues_com_total(df_pedidos: DataFrame) -> DataFrame:
    """(Verde) Filtra pedidos entregues e calcula valor_total sem gerar shuffle.

    Por que funciona sem Exchange: tanto `filter` quanto `withColumn` e `select`
    operam linha a linha dentro de cada particao isolada (transformacoes estreitas).
    """
    return (
        df_pedidos.filter(F.col("status") == "entregue")
        .withColumn(
            "valor_total",
            F.round(F.col("quantidade") * F.col("preco_unitario"), 2),
        )
        .select("id_pedido", "regiao", "categoria", "valor_total")
    )


def resumo_faturamento_por_regiao(df_pedidos: DataFrame) -> DataFrame:
    """(Amarelo) Resume pedidos entregues por regiao mantendo retorno preguicoso.

    Por que retornar DataFrame (e nao lista via collect): devolvendo o DataFrame,
    quem chama decide se quer gravar em Parquet, juntar com outra tabela ou
    aplicar take(10) no fim do pipeline.
    """
    df_entregues = filtrar_pedidos_entregues_com_total(df_pedidos)
    return (
        df_entregues.groupBy("regiao")
        .agg(
            F.count("*").alias("qtd_pedidos"),
            F.round(F.sum("valor_total"), 2).alias("faturamento_total"),
        )
        .orderBy(F.desc("faturamento_total"))
    )


def auditar_particoes_sul(df_pedidos: DataFrame) -> dict[str, object]:
    """(Vermelho) Filtra Sul sem repartition e audita particoes no proprio cluster.

    Por que funciona sem _jdf nem .rdd: usa a API publica `plano_fisico(df)`
    baseada em `explain()` e expressoes SQL nativas (`spark_partition_id()`).
    """
    df_sul = df_pedidos.filter(F.col("regiao") == "Sul")

    # Inspeciona o plano fisico do filtro pela API publica para comprovar ausencia de Exchange.
    houve_shuffle = "Exchange" in plano_fisico(df_sul)

    # Materializamos spark_partition_id() antes do groupBy porque funcoes
    # nao-deterministicas nao podem entrar diretamente dentro de agg(...).
    # O retorno tem no maximo 1 linha por particao (muito menor que a base toda).
    linhas_por_particao = (
        df_sul.withColumn("id_particao", F.spark_partition_id())
        .groupBy("id_particao")
        .agg(F.count("*").alias("linhas"))
        .collect()
    )

    return {
        "contagem_sul": sum(int(r["linhas"]) for r in linhas_por_particao),
        "particoes_com_dados": len(linhas_por_particao),
        "houve_shuffle_no_filtro": houve_shuffle,
    }
