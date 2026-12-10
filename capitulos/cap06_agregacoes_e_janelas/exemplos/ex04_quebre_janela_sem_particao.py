"""Exemplo 04 do Capitulo 6 (Quebre de proposito): SinglePartition e row_number nao deterministico."""

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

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


def demonstrar_nao_determinismo_sem_desempate(
    spark: SparkSession, df_multi_subclasse: DataFrame | None = None
) -> dict[str, object]:
    """Roda row_number() sem desempate com dois reparticionamentos distintos."""
    if df_multi_subclasse is None:
        linhas = [
            ("54.812.046/0001-34", f"SUB_{i:02d}", "2026-11-30", 1.30 + i * 0.01)
            for i in range(1, 9)
        ] + [
            ("56.545.142/0001-99", f"SUB_{i:02d}", "2026-11-30", 0.67 + i * 0.01)
            for i in range(1, 9)
        ]
        df_multi_subclasse = spark.createDataFrame(
            linhas, ["CNPJ_FUNDO_CLASSE", "ID_SUBCLASSE", "DT_COMPTC", "VL_QUOTA"]
        )

    janela_ambigua = Window.partitionBy("CNPJ_FUNDO_CLASSE").orderBy(F.desc("DT_COMPTC"))
    exec_a = (
        df_multi_subclasse.repartition(4, "ID_SUBCLASSE")
        .withColumn("rn", F.row_number().over(janela_ambigua))
        .filter(F.col("rn") == 1)
        .select("CNPJ_FUNDO_CLASSE", "ID_SUBCLASSE", "VL_QUOTA")
        .orderBy("CNPJ_FUNDO_CLASSE")
        .collect()
    )
    exec_b = (
        df_multi_subclasse.repartition(13, "VL_QUOTA")
        .withColumn("rn", F.row_number().over(janela_ambigua))
        .filter(F.col("rn") == 1)
        .select("CNPJ_FUNDO_CLASSE", "ID_SUBCLASSE", "VL_QUOTA")
        .orderBy("CNPJ_FUNDO_CLASSE")
        .collect()
    )
    mapa_a = {r["CNPJ_FUNDO_CLASSE"]: (r["ID_SUBCLASSE"], float(r["VL_QUOTA"])) for r in exec_a}
    mapa_b = {r["CNPJ_FUNDO_CLASSE"]: (r["ID_SUBCLASSE"], float(r["VL_QUOTA"])) for r in exec_b}
    mudaram = [cnpj for cnpj in mapa_a if mapa_a[cnpj] != mapa_b.get(cnpj)]
    return {
        "exec_a": [(k, *v) for k, v in sorted(mapa_a.items())],
        "exec_b": [(k, *v) for k, v in sorted(mapa_b.items())],
        "cnpjs_que_mudaram": mudaram,
    }


if __name__ == "__main__":
    spark = criar_sessao("cap06_ex04_sem_particao")
    try:
        print("=== Parte 1: Janela sem partitionBy -> SinglePartition ===")
        plano = demonstrar_janela_sem_particao(spark)
        for ln in plano.splitlines():
            if any(tok in ln for tok in ("Window", "Exchange", "SinglePartition", "Sort")):
                print(ln)

        print("\n=== Parte 2: row_number() sem desempate muda ao trocar repartition ===")
        res = demonstrar_nao_determinismo_sem_desempate(spark)
        print("Execucao A (repartition 4): ", res["exec_a"])
        print("Execucao B (repartition 13):", res["exec_b"])
        print("CNPJs que devolveram outra subclasse:", res["cnpjs_que_mudaram"])
    finally:
        spark.stop()
