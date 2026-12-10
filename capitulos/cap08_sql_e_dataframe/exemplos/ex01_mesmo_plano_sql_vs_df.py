"""Exemplo 01 do Capitulo 8: SQL e DataFrame geram o mesmo plano no Catalyst."""

from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.diagnostico import normalizar_plano, plano_fisico
from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_PEDIDOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def comparar_planos_sql_vs_df(spark: SparkSession) -> dict[str, object]:
    df_pedidos = spark.read.option("header", True).option("inferSchema", True).csv(str(CAMINHO_PEDIDOS))
    df_pedidos.createOrReplaceTempView("pedidos_varejo")

    df_via_api = (
        df_pedidos.filter(F.col("status") == "entregue")
        .groupBy("regiao")
        .agg(
            F.count("*").alias("qtd"),
            F.round(F.sum(F.col("quantidade") * F.col("preco_unitario")), 2).alias("faturamento"),
        )
        .orderBy(F.desc("faturamento"))
    )

    df_via_sql = spark.sql(
        """
        SELECT
            regiao,
            COUNT(*) AS qtd,
            ROUND(SUM(quantidade * preco_unitario), 2) AS faturamento
        FROM pedidos_varejo
        WHERE status = 'entregue'
        GROUP BY regiao
        ORDER BY faturamento DESC
        """
    )

    assertDataFrameEqual(df_via_api, df_via_sql)

    plano_api = plano_fisico(df_via_api, modo="simple")
    plano_sql = plano_fisico(df_via_sql, modo="simple")

    return {
        "resultados_iguais": True,
        "plano_api": plano_api,
        "plano_sql": plano_sql,
        "planos_identicos": normalizar_plano(plano_api) == normalizar_plano(plano_sql),
        "linhas": [(r["regiao"], r["qtd"], float(r["faturamento"])) for r in df_via_sql.collect()],
    }


if __name__ == "__main__":
    spark = criar_sessao("cap08_ex01_sql_vs_df")
    try:
        res = comparar_planos_sql_vs_df(spark)
        print(f"Resultados iguais (assertDataFrameEqual): {res['resultados_iguais']}")
        print(f"Planos físicos estruturalmente idênticos: {res['planos_identicos']}")
        print("\n=== Plano Físico (API DataFrame) ===")
        print(res["plano_api"])
        print("=== Plano Físico (Spark SQL) ===")
        print(res["plano_sql"])
    finally:
        spark.stop()
