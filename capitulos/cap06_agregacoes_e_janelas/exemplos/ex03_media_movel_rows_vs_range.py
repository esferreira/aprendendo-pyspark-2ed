"""Exemplo 03 do Capitulo 6: row_number vs rank vs dense_rank e media movel rowsBetween."""

from pyspark.sql import SparkSession, Window, functions as F

from aprendendo_pyspark.sessao import criar_sessao


def demonstrar_ranking_e_janela_movel(spark: SparkSession) -> dict[str, object]:
    # 1. Empate proposital para comparar row_number, rank e dense_rank
    dados_vendas = [
        ("Sul", "Ana", 500.0),
        ("Sul", "Bruno", 500.0),
        ("Sul", "Carla", 300.0),
    ]
    df_v = spark.createDataFrame(dados_vendas, ["regiao", "vendedor", "vendas"])
    j_rank = Window.partitionBy("regiao").orderBy(F.desc("vendas"), F.asc("vendedor"))
    j_empate = Window.partitionBy("regiao").orderBy(F.desc("vendas"))

    linhas_rank = (
        df_v.withColumns(
            {
                "row_num": F.row_number().over(j_rank),
                "rank": F.rank().over(j_empate),
                "dense_rank": F.dense_rank().over(j_empate),
            }
        )
        .orderBy("row_num")
        .collect()
    )

    # 2. Media movel de 3 dias consecutivos via rowsBetween(-2, 0)
    serie = [
        ("F1", 1, 10.0),
        ("F1", 2, 20.0),
        ("F1", 3, 30.0),
        ("F1", 4, 60.0),
    ]
    df_s = spark.createDataFrame(serie, ["fundo", "dia", "valor"])
    j_movel = Window.partitionBy("fundo").orderBy("dia").rowsBetween(-2, 0)
    linhas_movel = (
        df_s.withColumn("media_movel_3d", F.round(F.avg("valor").over(j_movel), 2))
        .orderBy("dia")
        .collect()
    )

    return {
        "ranking": [
            (r["vendedor"], r["vendas"], r["row_num"], r["rank"], r["dense_rank"])
            for r in linhas_rank
        ],
        "media_movel": [(r["dia"], r["valor"], r["media_movel_3d"]) for r in linhas_movel],
    }


if __name__ == "__main__":
    spark = criar_sessao("cap06_ex03_ranking_movel")
    try:
        res = demonstrar_ranking_e_janela_movel(spark)
        print("Ranking em empate (vendedor, vendas, row_number, rank, dense_rank):")
        for item in res["ranking"]:
            print(" ", item)
        print("Média móvel 3 dias (dia, valor, media_movel_3d):")
        for item in res["media_movel"]:
            print(" ", item)
    finally:
        spark.stop()
