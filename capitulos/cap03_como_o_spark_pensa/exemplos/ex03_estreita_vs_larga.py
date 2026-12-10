"""Exemplo 03 do Capitulo 3: transformacoes estreitas (narrow) vs largas (wide)."""

from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.diagnostico import plano_fisico
from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_DADOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def comparar_planos(spark: SparkSession) -> dict[str, str]:
    df_pedidos = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(CAMINHO_DADOS))
    )

    # Pipeline 1: apenas transformações estreitas (sem troca entre partições).
    df_estreito = (
        df_pedidos.filter(F.col("status") == "entregue")
        .withColumn(
            "valor_total",
            F.round(F.col("quantidade") * F.col("preco_unitario"), 2),
        )
        .select("id_pedido", "regiao", "valor_total")
    )

    # Pipeline 2: inclui groupBy (transformação larga -> gera Exchange / shuffle).
    df_largo = df_estreito.groupBy("regiao").agg(
        F.count("*").alias("qtd_pedidos"),
        F.round(F.sum("valor_total"), 2).alias("receita_total"),
    )

    return {
        "plano_estreito": plano_fisico(df_estreito),
        "plano_largo": plano_fisico(df_largo),
    }


if __name__ == "__main__":
    spark = criar_sessao("cap03_ex03_narrow_wide")
    planos = comparar_planos(spark)
    print("=== PLANO 1: TRANSFORMAÇÕES ESTREITAS (NARROW) ===")
    print(planos["plano_estreito"])
    print("\n=== PLANO 2: COM TRANSFORMAÇÃO LARGA (WIDE / SHUFFLE) ===")
    print(planos["plano_largo"])
    spark.stop()
