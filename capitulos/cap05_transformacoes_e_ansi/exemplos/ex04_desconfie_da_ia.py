"""Exemplo 04 do Capitulo 5: desconfie da IA que desliga o modo ANSI globalmente."""

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao


def comparar_ansi_desligado_vs_seguro(spark: SparkSession) -> dict[str, object]:
    dados = [("P1", 1000.0, 4), ("P2", 500.0, 0), ("P3", 600.0, 2)]
    df = spark.createDataFrame(dados, ["id", "receita", "unidades"])

    # Solucao ruim da IA: desliga ANSI na sessao inteira para silenciar divisao por zero.
    ansi_anterior = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    try:
        linhas_ia = (
            df.withColumn("ticket", F.col("receita") / F.col("unidades"))
            .orderBy("id")
            .collect()
        )
        resultado_ia = [(r["id"], r["ticket"]) for r in linhas_ia]
    finally:
        spark.conf.set("spark.sql.ansi.enabled", ansi_anterior)

    # Solucao segura: mantem ANSI ligado, trata divisor zero com try_divide e audita desvios.
    df_seguro = df.withColumns(
        {
            "ticket": F.try_divide(F.col("receita"), F.col("unidades")),
            "divisor_invalido": F.col("unidades") == 0,
        }
    )
    resultado_seguro = [
        (r["id"], r["ticket"], r["divisor_invalido"])
        for r in df_seguro.orderBy("id").collect()
    ]

    return {
        "resultado_ia_sem_aviso": resultado_ia,
        "resultado_seguro_auditado": resultado_seguro,
    }


if __name__ == "__main__":
    spark = criar_sessao("cap05_ex04_desconfie_ia")
    res = comparar_ansi_desligado_vs_seguro(spark)
    print("IA desligando ANSI (silencia erro sem marcar):", res["resultado_ia_sem_aviso"])
    print("Solução auditada (ANSI ativo + flag):        ", res["resultado_seguro_auditado"])
    spark.stop()
