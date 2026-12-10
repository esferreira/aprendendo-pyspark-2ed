"""Exemplo 01 do Capitulo 2: o primeiro 'Ola, Spark' no laboratorio local."""

from pyspark.sql import DataFrame, SparkSession

from aprendendo_pyspark.sessao import criar_sessao


def executar_ola_spark(spark: SparkSession) -> DataFrame:
    dados = [
        ("São Paulo", "SP", 11451999),
        ("Curitiba", "PR", 1773718),
        ("Recife", "PE", 1488920),
        ("Belém", "PA", 1303403),
    ]
    df_cidades = spark.createDataFrame(dados, ["cidade", "uf", "populacao"])
    print(f"Versão do Spark em execução: {spark.version}")
    df_cidades.show(truncate=False)
    return df_cidades


if __name__ == "__main__":
    spark = criar_sessao("cap02_ex01_ola_spark")
    executar_ola_spark(spark)
    spark.stop()
