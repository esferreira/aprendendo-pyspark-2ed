"""Exemplo 01 do Capitulo 5: select, filter, withColumns e when/otherwise."""

from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_PEDIDOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def classificar_pedidos(spark: SparkSession) -> list[tuple[object, ...]]:
    df_pedidos = spark.read.option("header", True).option("inferSchema", True).csv(str(CAMINHO_PEDIDOS))

    df_enriquecido = (
        df_pedidos.filter(F.col("status") == "entregue")
        .withColumns(
            {
                "valor_total": F.round(F.col("quantidade") * F.col("preco_unitario"), 2),
                "faixa_ticket": F.when(F.col("quantidade") * F.col("preco_unitario") >= 1000.0, "Alto")
                .when(F.col("quantidade") * F.col("preco_unitario") >= 300.0, "Medio")
                .otherwise("Baixo"),
            }
        )
        .select("id_pedido", "regiao", "valor_total", "faixa_ticket")
    )

    resumo = (
        df_enriquecido.groupBy("faixa_ticket")
        .agg(F.count("*").alias("qtd_pedidos"))
        .orderBy(F.desc("qtd_pedidos"))
        .collect()
    )
    return [(r["faixa_ticket"], r["qtd_pedidos"]) for r in resumo]


if __name__ == "__main__":
    spark = criar_sessao("cap05_ex01_transformacoes")
    for faixa, qtd in classificar_pedidos(spark):
        print(f"Faixa {faixa:<5} -> {qtd:>5} pedidos")
    spark.stop()
