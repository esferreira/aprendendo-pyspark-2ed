"""Exemplo 03 do Capitulo 8: SQL Pipe Syntax (|>) nativa no Apache Spark 4."""

from pathlib import Path

from pyspark.sql import SparkSession

from aprendendo_pyspark.formatacao import formatar_reais
from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_PEDIDOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def consultar_com_sql_pipe(spark: SparkSession) -> list[tuple[str, int, float]]:
    df_pedidos = spark.read.option("header", True).option("inferSchema", True).csv(str(CAMINHO_PEDIDOS))
    df_pedidos.createOrReplaceTempView("pedidos_pipe")

    df_res = spark.sql(
        """
        FROM pedidos_pipe
        |> WHERE status = 'entregue'
        |> EXTEND ROUND(quantidade * preco_unitario, 2) AS valor_total
        |> AGGREGATE COUNT(*) AS qtd, ROUND(SUM(valor_total), 2) AS faturamento
           GROUP BY regiao
        |> ORDER BY faturamento DESC
        """
    )
    return [(r["regiao"], int(r["qtd"]), float(r["faturamento"])) for r in df_res.collect()]


if __name__ == "__main__":
    spark = criar_sessao("cap08_ex03_sql_pipe")
    try:
        print("SQL Pipe Syntax (|>) — leitura sequencial de cima para baixo:")
        for regiao, qtd, fat in consultar_com_sql_pipe(spark):
            print(f"  {regiao:<14} | {qtd:>5} pedidos | {formatar_reais(fat)}")
    finally:
        spark.stop()
