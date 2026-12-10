"""Exemplo 01 do Capitulo 6: multiplas agregacoes e rollup com grouping()."""

from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.formatacao import formatar_reais
from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_PEDIDOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def resumir_rollup_regiao(spark: SparkSession) -> list[tuple[str, str, int, float]]:
    df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(CAMINHO_PEDIDOS))
        .filter(F.col("status") == "entregue")
        .withColumn("valor", F.col("quantidade") * F.col("preco_unitario"))
    )

    df_rollup = (
        df.rollup("regiao", "categoria")
        .agg(
            F.count("*").alias("qtd"),
            F.round(F.sum("valor"), 2).alias("faturamento"),
            F.grouping("regiao").alias("grp_regiao"),
            F.grouping("categoria").alias("grp_cat"),
        )
        .filter((F.col("grp_cat") == 1))
        .orderBy("grp_regiao", F.desc("faturamento"))
    )

    return [
        (
            r["regiao"] if r["grp_regiao"] == 0 else "TOTAL BRASIL",
            "Subtotal" if r["grp_regiao"] == 0 else "Total Geral",
            int(r["qtd"]),
            float(r["faturamento"]),
        )
        for r in df_rollup.collect()
    ]


if __name__ == "__main__":
    spark = criar_sessao("cap06_ex01_rollup")
    try:
        for regiao, tipo, qtd, fat in resumir_rollup_regiao(spark):
            print(f"{regiao:<14} | {tipo:<11} | pedidos={qtd:>5} | {formatar_reais(fat)}")
    finally:
        spark.stop()
