"""Solucoes comentadas dos exercicios do Capitulo 2."""

from pyspark.sql import DataFrame, SparkSession, functions as F


def criar_dataframe_cidades(spark: SparkSession) -> DataFrame:
    """(Verde) Cria DataFrame com 3 cidades brasileiras usando apenas API publica."""
    dados = [
        ("Salvador", "BA", 2418005),
        ("Fortaleza", "CE", 2428678),
        ("Manaus", "AM", 2063547),
    ]
    return spark.createDataFrame(dados, ["cidade", "uf", "populacao"])


def resumo_ambiente_sessao(spark: SparkSession) -> dict[str, object]:
    """(Amarelo) Le configuracoes publicas e valida um filtro simples em DataFrame."""
    df = spark.createDataFrame([("A", 10), ("B", 25), ("C", 5)], ["grupo", "valor"])
    contagem = df.filter(F.col("valor") >= 10).count()
    return {
        "versao_spark": spark.version,
        "particoes_shuffle": int(spark.conf.get("spark.sql.shuffle.partitions")),
        "contagem_teste": int(contagem),
    }


def diagnosticar_sessao(spark: SparkSession) -> dict[str, object]:
    """(Vermelho) Detecta modo de execucao de maneira portatil sem depender de _jdf."""
    if "connect" in type(spark).__module__:
        modo = "connect"
    else:
        try:
            _ = spark.sparkContext
            modo = "classico"
        except Exception:
            modo = "connect"

    linhas = spark.createDataFrame([(1,), (2,), (3,)], ["id"]).count()
    return {
        "versao": spark.version,
        "modo": modo,
        "linhas_validacao": int(linhas),
    }
