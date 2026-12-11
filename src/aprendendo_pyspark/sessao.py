"""Fabrica de sessao Spark padronizada para execucao local e testes."""

import os
from pathlib import Path
import sys
from pyspark.sql import SparkSession

PASTA_CONF_PADRAO = Path(__file__).resolve().parents[2] / "conf"


def criar_sessao(
    nome_app: str = "aprendendo_pyspark",
    master: str = "local[2]",
    particoes_shuffle: int = 4,
    memoria_driver: str | None = None,
) -> SparkSession:
    """Cria ou reutiliza uma SparkSession configurada para o ambiente do livro.

    Args:
        nome_app: Nome exibido na Spark UI e nos logs do driver.
        master: Endereco do cluster ou execucao local (ex.: 'local[2]', 'local[*]').
        particoes_shuffle: Quantidade de particoes usadas apos operacoes wide.
        memoria_driver: Memoria opcional da JVM do driver (ex.: '512m', '2g').
    """
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    if PASTA_CONF_PADRAO.exists():
        os.environ.setdefault("SPARK_CONF_DIR", str(PASTA_CONF_PADRAO))

    builder = (
        SparkSession.builder.appName(nome_app)
        .master(master)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", str(particoes_shuffle))
        .config("spark.ui.showConsoleProgress", "false")
    )
    if memoria_driver:
        builder = builder.config("spark.driver.memory", memoria_driver)
    sessao = builder.getOrCreate()
    sessao.sparkContext.setLogLevel("ERROR")
    return sessao
