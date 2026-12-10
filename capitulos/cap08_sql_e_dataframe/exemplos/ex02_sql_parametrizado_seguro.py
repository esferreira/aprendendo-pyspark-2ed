"""Exemplo 02 do Capitulo 8: consultas SQL parametrizadas seguras com args={}."""

from pathlib import Path

from pyspark.sql import SparkSession

from aprendendo_pyspark.formatacao import formatar_reais
from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_PEDIDOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def consultar_pedidos_parametrizado(
    spark: SparkSession, regiao: str = "Sul", status: str = "entregue"
) -> list[tuple[str, int, float]]:
    df_pedidos = spark.read.option("header", True).option("inferSchema", True).csv(str(CAMINHO_PEDIDOS))
    df_pedidos.createOrReplaceTempView("pedidos_param")

    df_res = spark.sql(
        """
        SELECT
            categoria,
            COUNT(*) AS qtd,
            ROUND(SUM(quantidade * preco_unitario), 2) AS faturamento
        FROM pedidos_param
        WHERE regiao = :regiao
          AND status = :status
        GROUP BY categoria
        ORDER BY faturamento DESC
        """,
        args={"regiao": regiao, "status": status},
    )
    return [(r["categoria"] or "Sem categoria", int(r["qtd"]), float(r["faturamento"])) for r in df_res.collect()]


if __name__ == "__main__":
    spark = criar_sessao("cap08_ex02_sql_param")
    try:
        print("Resumo região Sul (consulta parametrizada via args={}):")
        for cat, qtd, fat in consultar_pedidos_parametrizado(spark):
            print(f"  {cat:<15} | {qtd:>4} pedidos | {formatar_reais(fat)}")
    finally:
        spark.stop()
