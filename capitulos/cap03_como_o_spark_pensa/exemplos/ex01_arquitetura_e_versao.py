"""Exemplo 01 do Capitulo 3: inspecionando Driver, SparkSession e versao real."""

from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao


def executar(spark: SparkSession | None = None) -> dict[str, object]:
    """Cria a SparkSession e coleta metadados reais da arquitetura local."""
    criada_localmente = spark is None
    if spark is None:
        spark = criar_sessao("cap03_ex01_arquitetura")

    try:
        # No modo Classic ha SparkContext e Spark UI local; no Spark Connect nao.
        if hasattr(spark, "sparkContext") and not getattr(spark, "is_connect", False):
            try:
                sc = spark.sparkContext
                mestre = sc.master
                paralelismo = sc.defaultParallelism
                url_ui = sc.uiWebUrl
            except Exception:
                mestre = "spark_connect"
                paralelismo = None
                url_ui = None
        else:
            mestre = "spark_connect"
            paralelismo = None
            url_ui = None

        info = {
            "versao_spark": spark.version,
            "nome_aplicacao": spark.conf.get("spark.app.name"),
            "mestre": mestre,
            "paralelismo_padrao": paralelismo,
            "url_spark_ui": url_ui,
            "particoes_shuffle": spark.conf.get("spark.sql.shuffle.partitions"),
        }
        return info
    finally:
        if criada_localmente:
            spark.stop()


if __name__ == "__main__":
    dados_sessao = executar()
    for chave, valor in dados_sessao.items():
        print(f"{chave}: {valor}")
