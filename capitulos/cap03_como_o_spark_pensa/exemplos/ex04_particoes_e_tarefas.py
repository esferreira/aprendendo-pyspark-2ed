"""Exemplo 04 do Capitulo 3: particoes, repartition, coalesce e paralelismo."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_DADOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def contar_por_particao(df: DataFrame) -> list[tuple[int, int]]:
    contagens = (
        df.withColumn("id_particao", F.spark_partition_id())
        .groupBy("id_particao")
        .agg(F.count("*").alias("linhas"))
        .orderBy("id_particao")
        .collect()
    )
    return [(row["id_particao"], row["linhas"]) for row in contagens]


def explorar_particoes(spark: SparkSession) -> dict[str, object]:
    df_pedidos = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(CAMINHO_DADOS))
    )

    inicial = contar_por_particao(df_pedidos)
    reparticionado = contar_por_particao(df_pedidos.repartition(4))
    reduzido_2 = contar_por_particao(df_pedidos.repartition(4).coalesce(2))

    # Mini-experimento: coalesce(1) colapsa a etapa imediatamente anterior para 1 tarefa.
    df_4_particoes = df_pedidos.repartition(4)
    particoes_antes_filtro = (
        df_4_particoes.filter(F.col("status") == "entregue")
        .select(F.spark_partition_id().alias("id_particao"))
        .distinct()
        .count()
    )
    particoes_com_coalesce_1 = (
        df_4_particoes.filter(F.col("status") == "entregue")
        .coalesce(1)
        .select(F.spark_partition_id().alias("id_particao"))
        .distinct()
        .count()
    )

    return {
        "inicial": inicial,
        "repartition_4": reparticionado,
        "coalesce_2": reduzido_2,
        "particoes_ativas_sem_coalesce": particoes_antes_filtro,
        "particoes_ativas_com_coalesce_1": particoes_com_coalesce_1,
    }


if __name__ == "__main__":
    spark = criar_sessao("cap03_ex04_particoes")
    dist = explorar_particoes(spark)
    for etapa in ("inicial", "repartition_4", "coalesce_2"):
        particoes = dist[etapa]
        print(f"\n[{etapa}] total de partições com dados = {len(particoes)}")
        for pid, qtd in particoes:
            print(f"  partição {pid}: {qtd} linhas")

    print("\n=== Efeito de coalesce(1) no paralelismo ===")
    print(f"Partições processadas sem coalesce(1): {dist['particoes_ativas_sem_coalesce']}")
    print(f"Partições processadas com coalesce(1): {dist['particoes_ativas_com_coalesce_1']}")
    spark.stop()
