"""Exemplo 02 do Capitulo 7: left_semi, left_anti e armadilha de NULL em chaves."""

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao


def demonstrar_semi_anti_e_nulos(spark: SparkSession) -> dict[str, object]:
    df_pedidos = spark.createDataFrame(
        [("P1", "C1"), ("P2", "C9"), ("P3", None)],
        ["id_pedido", "id_cliente"],
    )
    df_clientes = spark.createDataFrame(
        [("C1", "Ana"), ("C1", "Ana Filial"), (None, "Sem Cadastro")],
        ["id_cliente", "nome"],
    )

    # left_semi nao duplica P1 mesmo com duas linhas 'C1' em df_clientes, nem traz colunas da direita.
    semi = [
        (r["id_pedido"], r["id_cliente"])
        for r in df_pedidos.join(df_clientes, on="id_cliente", how="left_semi")
        .orderBy("id_pedido")
        .collect()
    ]
    anti = [
        (r["id_pedido"], r["id_cliente"])
        for r in df_pedidos.join(df_clientes, on="id_cliente", how="left_anti")
        .orderBy("id_pedido")
        .collect()
    ]

    # Join padrao usa '=' (NULL == NULL da falso); eqNullSafe ('<=>') casa NULL com NULL.
    join_igual = df_pedidos.join(
        df_clientes, df_pedidos["id_cliente"] == df_clientes["id_cliente"], "inner"
    ).count()
    join_null_safe = df_pedidos.join(
        df_clientes, df_pedidos["id_cliente"].eqNullSafe(df_clientes["id_cliente"]), "inner"
    ).count()

    return {
        "left_semi": semi,
        "left_anti": anti,
        "inner_igual_padrao": join_igual,
        "inner_eqNullSafe": join_null_safe,
    }


if __name__ == "__main__":
    spark = criar_sessao("cap07_ex02_semi_anti")
    try:
        res = demonstrar_semi_anti_e_nulos(spark)
        print("left_semi (pedidos com cliente, sem duplicar C1):", res["left_semi"])
        print("left_anti (pedidos sem match, incluindo NULL):    ", res["left_anti"])
        print(f"inner padrao (==): {res['inner_igual_padrao']} linhas | eqNullSafe (<=>): {res['inner_eqNullSafe']} linhas")
    finally:
        spark.stop()
