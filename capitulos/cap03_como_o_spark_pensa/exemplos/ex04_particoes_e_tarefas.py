"""Exemplo 04 do Capitulo 3: inspecionando particoes e tarefas sem depender de RDD."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_DADOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def contar_por_particao(df: DataFrame) -> list[tuple[int, int]]:
    """Retorna lista ordenada de (id_particao, quantidade_linhas) usando SQL puro."""
    contagens = (
        df.withColumn("id_particao", F.spark_partition_id())
        .groupBy("id_particao")
        .agg(F.count("*").alias("linhas"))
        .orderBy("id_particao")
        .collect()
    )
    return [(row["id_particao"], row["linhas"]) for row in contagens]


def executar(spark: SparkSession | None = None) -> dict[str, list[tuple[int, int]]]:
    """Compara a distribuicao de linhas entre leitura inicial, repartition e coalesce."""
    criada_localmente = spark is None
    if spark is None:
        spark = criar_sessao("cap03_ex04_particoes")

    try:
        df_pedidos = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(CAMINHO_DADOS))
        )

        inicial = contar_por_particao(df_pedidos)
        reparticionado = contar_por_particao(df_pedidos.repartition(4))
        reduzido = contar_por_particao(df_pedidos.repartition(4).coalesce(2))

        return {
            "inicial": inicial,
            "repartition_4": reparticionado,
            "coalesce_2": reduzido,
        }
    finally:
        if criada_localmente:
            spark.stop()


if __name__ == "__main__":
    dist = executar()
    for etapa, particoes in dist.items():
        print(f"\n[{etapa}] total de particoes com dados = {len(particoes)}")
        for pid, qtd in particoes:
            print(f"  particao {pid}: {qtd} linhas")
