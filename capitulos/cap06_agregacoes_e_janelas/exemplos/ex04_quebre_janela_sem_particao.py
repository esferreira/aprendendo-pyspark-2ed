"""Exemplo 04 do Capitulo 6 (Quebre de proposito): Window sem partitionBy gera SinglePartition."""

from pyspark.sql import SparkSession, Window, functions as F

from aprendendo_pyspark.diagnostico import plano_fisico
from aprendendo_pyspark.sessao import criar_sessao


def demonstrar_janela_sem_particao(spark: SparkSession) -> str:
    df = spark.createDataFrame(
        [("Sudeste", "P1", 100.0), ("Sul", "P2", 250.0), ("Sudeste", "P3", 180.0)],
        ["regiao", "pedido", "valor"],
    )
    janela_global = Window.orderBy(F.desc("valor"))
    df_global = df.withColumn("rank_global", F.row_number().over(janela_global))
    return plano_fisico(df_global, modo="simple")


if __name__ == "__main__":
    spark = criar_sessao("cap06_ex04_sem_particao")
    try:
        plano = demonstrar_janela_sem_particao(spark)
        for ln in plano.splitlines():
            if any(tok in ln for tok in ("Window", "Exchange", "SinglePartition", "Sort")):
                print(ln)
    finally:
        spark.stop()
