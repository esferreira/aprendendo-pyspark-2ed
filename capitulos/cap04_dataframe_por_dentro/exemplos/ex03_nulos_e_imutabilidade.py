"""Exemplo 03 do Capitulo 4: imutabilidade, nulos e diferenca para strings vazias."""

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao


def demonstrar_nulos_e_imutabilidade(spark: SparkSession) -> dict[str, object]:
    dados = [
        ("P1", "Eletronicos", 100.0),
        ("P2", "", 50.0),
        ("P3", None, 80.0),
        ("P4", "N/A", None),
    ]
    df_original = spark.createDataFrame(dados, ["id_pedido", "categoria", "valor"])

    # Normaliza "" e "N/A" para NULL antes de aplicar coalesce ou preenchimento pontual.
    df_limpo = df_original.withColumn(
        "categoria_limpa",
        F.when(F.trim(F.col("categoria")).isin("", "N/A"), F.lit(None)).otherwise(
            F.col("categoria")
        ),
    ).na.fill({"categoria_limpa": "Sem categoria"})

    return {
        "colunas_original": df_original.columns,
        "colunas_limpo": df_limpo.columns,
        "linhas_limpo": [
            (r["id_pedido"], r["categoria_limpa"], r["valor"])
            for r in df_limpo.collect()
        ],
    }


if __name__ == "__main__":
    spark = criar_sessao("cap04_ex03_nulos")
    res = demonstrar_nulos_e_imutabilidade(spark)
    print("Colunas do df_original (imutável):", res["colunas_original"])
    print("Colunas do df_limpo:              ", res["colunas_limpo"])
    print("Linhas tratadas:", res["linhas_limpo"])
    spark.stop()
