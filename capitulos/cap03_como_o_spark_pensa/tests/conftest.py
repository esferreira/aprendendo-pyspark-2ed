"""Fixtures de teste compartilhadas para o Capitulo 3."""

from pathlib import Path
import pytest
from pyspark.sql import DataFrame, SparkSession


@pytest.fixture(scope="session")
def df_pedidos_amostra(spark: SparkSession) -> DataFrame:
    """Carrega o arquivo sintetico oficial gerado para os testes."""
    caminho = Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
    return spark.read.option("header", True).option("inferSchema", True).csv(str(caminho))
