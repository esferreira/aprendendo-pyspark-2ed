"""Exemplo 03 do Capitulo 7: BroadcastHashJoin vs SortMergeJoin no plano fisico."""

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.diagnostico import plano_fisico
from aprendendo_pyspark.sessao import criar_sessao


def comparar_estrategias_join(spark: SparkSession) -> dict[str, str]:
    df_fatos = spark.range(0, 50_000).withColumn("uf_id", (F.col("id") % 5).cast("int"))
    df_dim = spark.createDataFrame(
        [(0, "SP"), (1, "RJ"), (2, "MG"), (3, "RS"), (4, "BA")],
        ["uf_id", "sigla"],
    )

    anterior = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    try:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        df_sort_merge = df_fatos.join(df_dim, on="uf_id", how="inner")
        plano_smj = plano_fisico(df_sort_merge, modo="simple")

        df_broadcast = df_fatos.join(F.broadcast(df_dim), on="uf_id", how="inner")
        plano_bhj = plano_fisico(df_broadcast, modo="simple")

        return {
            "plano_sort_merge": plano_smj,
            "plano_broadcast": plano_bhj,
        }
    finally:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", anterior)


if __name__ == "__main__":
    spark = criar_sessao("cap07_ex03_broadcast")
    try:
        planos = comparar_estrategias_join(spark)
        print("=== Sem broadcast (SortMergeJoin + Exchange) ===")
        for ln in planos["plano_sort_merge"].splitlines():
            if any(k in ln for k in ("Join", "Exchange")):
                print(" ", ln)
        print("=== Com F.broadcast(df_dim) (BroadcastHashJoin) ===")
        for ln in planos["plano_broadcast"].splitlines():
            if any(k in ln for k in ("Join", "BroadcastExchange")):
                print(" ", ln)
    finally:
        spark.stop()
