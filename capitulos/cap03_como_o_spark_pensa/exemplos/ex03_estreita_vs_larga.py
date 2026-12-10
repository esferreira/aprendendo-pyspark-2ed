"""Exemplo 03 do Capitulo 3: transformacoes estreitas (narrow) vs largas (wide)."""

from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_DADOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def executar(spark: SparkSession | None = None) -> dict[str, str]:
    """Gera e captura os planos fisicos formatados para pipeline narrow e wide."""
    criada_localmente = spark is None
    if spark is None:
        spark = criar_sessao("cap03_ex03_narrow_wide")

    try:
        df_pedidos = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(CAMINHO_DADOS))
        )

        # Pipeline 1: apenas transformacoes estreitas (sem troca entre particoes).
        df_estreito = (
            df_pedidos.filter(F.col("status") == "entregue")
            .withColumn(
                "valor_total",
                F.round(F.col("quantidade") * F.col("preco_unitario"), 2),
            )
            .select("id_pedido", "regiao", "valor_total")
        )

        # Pipeline 2: inclui groupBy (transformacao larga -> gera Exchange / shuffle).
        df_largo = df_estreito.groupBy("regiao").agg(
            F.count("*").alias("qtd_pedidos"),
            F.round(F.sum("valor_total"), 2).alias("receita_total"),
        )

        plano_estreito = df_estreito._jdf.queryExecution().simpleString()
        plano_largo = df_largo._jdf.queryExecution().simpleString()

        return {
            "plano_estreito": plano_estreito,
            "plano_largo": plano_largo,
        }
    finally:
        if criada_localmente:
            spark.stop()


if __name__ == "__main__":
    planos = executar()
    print("=== PLANO 1: TRANSFORMACOES ESTREITAS (NARROW) ===")
    print(planos["plano_estreito"])
    print("\n=== PLANO 2: COM TRANSFORMACAO LARGA (WIDE / SHUFFLE) ===")
    print(planos["plano_largo"])
