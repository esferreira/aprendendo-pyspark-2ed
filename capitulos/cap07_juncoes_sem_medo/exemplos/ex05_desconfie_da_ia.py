"""Exemplo 05 do Capitulo 7 (Desconfie da IA): join sem checar cardinalidade infla faturamento."""

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao


def comparar_join_ia_vs_auditado(spark: SparkSession) -> dict[str, object]:
    df_vendas = spark.createDataFrame(
        [("V1", "C1", 100.0), ("V2", "C2", 200.0)],
        ["id_venda", "id_cliente", "valor"],
    )
    # Tabela de dimensao com chave duplicada (C1 aparece em 2 enderecos/contratos)
    df_clientes = spark.createDataFrame(
        [("C1", "SP"), ("C1", "RJ"), ("C2", "MG")],
        ["id_cliente", "uf"],
    )

    faturamento_real = float(df_vendas.agg(F.sum("valor")).collect()[0][0])

    # Codigo gerado pela IA: faz left join direto sem auditar duplicidade na tabela direita
    df_ia = df_vendas.join(df_clientes, on="id_cliente", how="left")
    linhas_ia = df_ia.count()
    faturamento_ia = float(df_ia.agg(F.sum("valor")).collect()[0][0])

    # Versao auditada: deduplica dimensao para a chave ficar unica e checa invariante de contagem
    df_cli_unico = df_clientes.dropDuplicates(["id_cliente"])
    df_ok = df_vendas.join(df_cli_unico, on="id_cliente", how="left")
    linhas_ok = df_ok.count()
    faturamento_ok = float(df_ok.agg(F.sum("valor")).collect()[0][0])

    return {
        "linhas_originais": df_vendas.count(),
        "linhas_ia": linhas_ia,
        "linhas_ok": linhas_ok,
        "faturamento_real": faturamento_real,
        "faturamento_ia": faturamento_ia,
        "faturamento_ok": faturamento_ok,
    }


if __name__ == "__main__":
    spark = criar_sessao("cap07_ex05_desconfie_ia")
    try:
        res = comparar_join_ia_vs_auditado(spark)
        print(f"Vendas reais: {res['linhas_originais']} linhas | soma={res['faturamento_real']:.2f}")
        print(f"Versão IA (join sem auditoria): {res['linhas_ia']} linhas | soma={res['faturamento_ia']:.2f}")
        print(f"Versão corrigida (dimensão 1:1): {res['linhas_ok']} linhas | soma={res['faturamento_ok']:.2f}")
    finally:
        spark.stop()
