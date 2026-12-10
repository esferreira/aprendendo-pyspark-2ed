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
) -> SparkSession:
    """Cria ou reutiliza uma SparkSession configurada para o ambiente do livro.

    Args:
        nome_app: Nome exibido na Spark UI e nos logs do driver.
        master: Endereco do cluster ou execucao local (ex.: 'local[2]', 'local[*]').
        particoes_shuffle: Quantidade de particoes usadas apos operacoes wide.
    """
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    if PASTA_CONF_PADRAO.exists():
        os.environ.setdefault("SPARK_CONF_DIR", str(PASTA_CONF_PADRAO))

    sessao = (
        SparkSession.builder.appName(nome_app)
        .master(master)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", str(particoes_shuffle))
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    sessao.sparkContext.setLogLevel("ERROR")
    return sessao
