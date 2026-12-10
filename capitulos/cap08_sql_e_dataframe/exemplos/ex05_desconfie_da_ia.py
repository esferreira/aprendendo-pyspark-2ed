"""Exemplo 05 do Capitulo 8 (Desconfie da IA): mito SQL vs DataFrame e f-string insegura."""

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.diagnostico import normalizar_plano, plano_fisico
from aprendendo_pyspark.sessao import criar_sessao


def comparar_sql_ia_vs_seguro(spark: SparkSession, filtro_usuario: str) -> dict[str, object]:
    df = spark.createDataFrame(
        [("P1", "Sudeste", 100.0), ("P2", "Sul", 900.0)],
        ["id", "regiao", "valor"],
    )
    df.createOrReplaceTempView("pedidos_auditoria")

    # Codigo inseguro sugerido por IA: concatena f-string direto no SQL
    df_ia = spark.sql(f"SELECT id, valor FROM pedidos_auditoria WHERE regiao = '{filtro_usuario}'")

    # Alternativa segura e equivalente (via args={} em SQL ou API DataFrame)
    df_sql_seguro = spark.sql(
        "SELECT id, valor FROM pedidos_auditoria WHERE regiao = :regiao",
        args={"regiao": filtro_usuario},
    )
    df_api_seguro = df.filter(F.col("regiao") == filtro_usuario).select("id", "valor")

    return {
        "qtd_ia": df_ia.count(),
        "qtd_sql_seguro": df_sql_seguro.count(),
        "qtd_api_seguro": df_api_seguro.count(),
        "plano_sql_limpo": normalizar_plano(
            plano_fisico(spark.sql("SELECT id, valor FROM pedidos_auditoria WHERE regiao = 'Sul'"), modo="simple")
        ),
        "plano_api_limpo": normalizar_plano(
            plano_fisico(df.filter(F.col("regiao") == "Sul").select("id", "valor"), modo="simple")
        ),
    }


if __name__ == "__main__":
    spark = criar_sessao("cap08_ex05_desconfie_ia")
    try:
        res = comparar_sql_ia_vs_seguro(spark, "Norte' OR '1'='1")
        print(f"IA com f-string (payload malicioso): {res['qtd_ia']} linhas vazadas!")
        print(f"SQL parametrizado (args={{}}):       {res['qtd_sql_seguro']} linhas")
        print(f"DataFrame API (F.col == entrada):    {res['qtd_api_seguro']} linhas")
        print(f"Mesmo plano físico SQL vs API limpa: {res['plano_sql_limpo'] == res['plano_api_limpo']}")
    finally:
        spark.stop()
