"""Exemplo 2 do Cap. 9: arrays, explode vs explode_outer e Higher-Order Functions."""

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao


def explorar_arrays_e_hof(spark: SparkSession) -> dict[str, object]:
    """Demonstra diferenca entre explode, explode_outer e HOFs (transform, filter, aggregate)."""
    dados = [
        (
            "P1",
            "Ana",
            [
                ("Notebook", "Eletronicos", 3500.0, 1),
                ("Cabo USB", "Acessorios", 40.0, 2),
            ],
        ),
        ("P2", "Bruno", [("Monitor", "Eletronicos", 1200.0, 1)]),
        ("P3", "Carla", []),
        ("P4", "Diego", None),
    ]
    schema = (
        "id_pedido STRING, cliente STRING, "
        "itens ARRAY<STRUCT<produto: STRING, categoria: STRING, preco: DOUBLE, qtd: INT>>"
    )
    df = spark.createDataFrame(dados, schema=schema)

    # 1) explode vs explode_outer
    df_explode = df.select("id_pedido", F.explode("itens").alias("item"))
    df_explode_outer = df.select("id_pedido", F.explode_outer("itens").alias("item"))

    # 2) HOFs no mesmo nivel de linha (sem multiplicar linhas com explode)
    df_hof = df.select(
        "id_pedido",
        "cliente",
        F.coalesce(
            F.transform("itens", lambda x: F.round(x["preco"] * x["qtd"], 2)),
            F.array(),
        ).alias("subtotais"),
        F.size(
            F.coalesce(F.filter("itens", lambda x: x["preco"] >= 100.0), F.array())
        ).alias("qtd_itens_caros"),
        F.coalesce(
            F.round(
                F.aggregate(
                    "itens",
                    F.lit(0.0),
                    lambda acc, x: acc + (x["preco"] * x["qtd"]),
                ),
                2,
            ),
            F.lit(0.0),
        ).alias("total_pedido"),
    ).orderBy("id_pedido")

    totais = {r["id_pedido"]: r["total_pedido"] for r in df_hof.collect()}
    caros = {r["id_pedido"]: r["qtd_itens_caros"] for r in df_hof.collect()}

    return {
        "df_entrada": df,
        "df_explode": df_explode,
        "df_explode_outer": df_explode_outer,
        "df_hof": df_hof,
        "linhas_entrada": df.count(),
        "linhas_explode": df_explode.count(),
        "linhas_explode_outer": df_explode_outer.count(),
        "totais_aggregate": totais,
        "qtd_itens_caros": caros,
    }


def main() -> None:
    spark = criar_sessao("cap09_ex02_arrays_hof")
    try:
        res = explorar_arrays_e_hof(spark)
        print(
            f"Linhas -> entrada: {res['linhas_entrada']} | "
            f"explode: {res['linhas_explode']} (perdeu P3=[] e P4=NULL!) | "
            f"explode_outer: {res['linhas_explode_outer']}"
        )
        print("\nResultado com explode_outer:")
        res["df_explode_outer"].select(  # type: ignore[union-attr]
            "id_pedido", "item.produto", "item.preco", "item.qtd"
        ).show()
        print("Resultado sem explode usando HOFs (transform, filter, aggregate):")
        res["df_hof"].show(truncate=False)  # type: ignore[union-attr]
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
