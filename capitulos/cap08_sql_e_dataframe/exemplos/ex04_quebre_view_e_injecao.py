"""Exemplo 04 do Capitulo 8 (Quebre de proposito): view inexistente e SQL injection."""

import logging

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao


def demonstrar_erros_sql(spark: SparkSession) -> dict[str, object]:
    df = spark.createDataFrame(
        [("P1", "Sul", 100.0), ("P2", "Norte", 250.0)],
        ["id", "regiao", "valor"],
    )
    df.createOrReplaceTempView("pedidos_seguros")

    # 1. Erro TABLE_OR_VIEW_NOT_FOUND ao consultar global_temp nao registrada
    loggers = [
        logging.getLogger("DataFrameQueryContextLogger"),
        logging.getLogger("SQLQueryContextLogger"),
    ]
    estados = [lg.disabled for lg in loggers]
    for lg in loggers:
        lg.disabled = True
    erro_view = ""
    try:
        try:
            spark.sql("SELECT * FROM global_temp.view_nao_registrada").collect()
        except AnalysisException as exc:
            erro_view = exc.getCondition() or type(exc).__name__
    finally:
        for lg, ant in zip(loggers, estados):
            lg.disabled = ant

    # 2. Entrada maliciosa de filtro (SQL injection em f-string vs args={})
    entrada_suspeita = "Sul' OR '1'='1"
    qtd_fstring_vulneravel = spark.sql(
        f"SELECT * FROM pedidos_seguros WHERE regiao = '{entrada_suspeita}'"
    ).count()
    qtd_args_seguro = spark.sql(
        "SELECT * FROM pedidos_seguros WHERE regiao = :regiao",
        args={"regiao": entrada_suspeita},
    ).count()

    return {
        "erro_view": erro_view,
        "qtd_fstring_vulneravel": qtd_fstring_vulneravel,
        "qtd_args_seguro": qtd_args_seguro,
    }


if __name__ == "__main__":
    spark = criar_sessao("cap08_ex04_erros_sql")
    try:
        res = demonstrar_erros_sql(spark)
        print(f"Erro ao consultar view não registrada: {res['erro_view']}")
        print(f"Linhas vazadas via f-string (SQL injection): {res['qtd_fstring_vulneravel']} de 2")
        print(f"Linhas com args={{}} (entrada literal):    {res['qtd_args_seguro']} de 2")
    finally:
        spark.stop()
