"""Exemplo 03 do Capitulo 5: modo ANSI padrao no Spark 4.3 e funcoes try_*."""

import logging

from pyspark.errors import ArithmeticException, NumberFormatException, PySparkException
from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao


def demonstrar_ansi_spark4(spark: SparkSession) -> dict[str, object]:
    ansi_ativo = spark.conf.get("spark.sql.ansi.enabled")

    logger_qc = logging.getLogger("DataFrameQueryContextLogger")
    anterior = logger_qc.disabled
    logger_qc.disabled = True
    spark.sparkContext.setLogLevel("FATAL")
    try:
        # 1. Texto invalido convertido para INT
        df_texto = spark.createDataFrame([("10",), ("abc",)], ["texto"])
        erro_cast = ""
        try:
            df_texto.select(F.col("texto").cast("int")).collect()
        except (NumberFormatException, PySparkException) as exc:
            erro_cast = exc.getCondition() or type(exc).__name__

        # 2. Divisao por zero em modo ANSI
        df_div = spark.createDataFrame([(100.0, 2.0), (100.0, 0.0)], ["total", "qtd"])
        erro_div = ""
        try:
            df_div.select(F.col("total") / F.col("qtd")).collect()
        except (ArithmeticException, PySparkException) as exc:
            erro_div = exc.getCondition() or type(exc).__name__

        # 3. Estouro de inteiro (INT_MAX + 1) em conta aritmetica
        df_ovf = spark.createDataFrame([(2_147_483_647,)], schema="n INT")
        erro_ovf = ""
        try:
            df_ovf.select(F.col("n") + F.lit(1)).collect()
        except (ArithmeticException, PySparkException) as exc:
            erro_ovf = exc.getCondition() or type(exc).__name__

        # 4. Estouro ao converter BIGINT para INT (CAST_OVERFLOW)
        df_big = spark.createDataFrame([(9_999_999_999_999,)], schema="n BIGINT")
        erro_cast_ovf = ""
        try:
            df_big.select(F.col("n").cast("int")).collect()
        except (ArithmeticException, PySparkException) as exc:
            erro_cast_ovf = exc.getCondition() or type(exc).__name__

        # Alternativas seguras mantendo ANSI ativo
        seguro_cast = [r[0] for r in df_texto.select(F.expr("try_cast(texto AS INT)")).collect()]
        seguro_div = [r[0] for r in df_div.select(F.try_divide("total", "qtd")).collect()]
        seguro_add = [r[0] for r in df_ovf.select(F.try_add(F.col("n"), F.lit(1))).collect()]
        seguro_cast_ovf = [r[0] for r in df_big.select(F.expr("try_cast(n AS INT)")).collect()]

        return {
            "ansi_padrao": ansi_ativo,
            "erro_cast": erro_cast,
            "erro_div": erro_div,
            "erro_ovf": erro_ovf,
            "erro_cast_ovf": erro_cast_ovf,
            "seguro_cast": seguro_cast,
            "seguro_div": seguro_div,
            "seguro_add": seguro_add,
            "seguro_cast_ovf": seguro_cast_ovf,
        }
    finally:
        spark.sparkContext.setLogLevel("WARN")
        logger_qc.disabled = anterior


if __name__ == "__main__":
    spark = criar_sessao("cap05_ex03_ansi")
    res = demonstrar_ansi_spark4(spark)
    print(f"spark.sql.ansi.enabled (padrão Spark 4.3): {res['ansi_padrao']}")
    print(f"Erro 1 (cast 'abc' -> INT):    {res['erro_cast']} -> try_cast: {res['seguro_cast']}")
    print(f"Erro 2 (divisão por zero):     {res['erro_div']} -> try_divide: {res['seguro_div']}")
    print(f"Erro 3 (conta INT_MAX + 1):    {res['erro_ovf']} -> try_add: {res['seguro_add']}")
    print(f"Erro 4 (cast BIGINT -> INT):   {res['erro_cast_ovf']} -> try_cast: {res['seguro_cast_ovf']}")
    spark.stop()
