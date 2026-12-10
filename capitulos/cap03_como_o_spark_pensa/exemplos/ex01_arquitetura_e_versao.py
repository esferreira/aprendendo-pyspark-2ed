"""Exemplo 01 do Capitulo 3: inspecionando Driver, SparkSession e versao real."""

from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao


def inspecionar_sessao(spark: SparkSession) -> None:
    sc = spark.sparkContext
    print(f"Versão do Spark:       {spark.version}")
    print(f"Mestre (cluster):      {sc.master}")
    print(f"Paralelismo padrão:    {sc.defaultParallelism}")
    print(f"Spark UI:              {sc.uiWebUrl}")
    print(f"Partições pós-shuffle: {spark.conf.get('spark.sql.shuffle.partitions')}")


if __name__ == "__main__":
    spark = criar_sessao("cap03_ex01_arquitetura")
    inspecionar_sessao(spark)
    spark.stop()
