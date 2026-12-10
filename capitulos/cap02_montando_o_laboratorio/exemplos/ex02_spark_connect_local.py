"""Exemplo 02 do Capitulo 2: conectando via Spark Connect (local[2] ou sc://localhost)."""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.utils import is_remote


def testar_spark_connect(endereco: str = "local[2]") -> None:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = SparkSession.builder.remote(endereco).getOrCreate()
    try:
        print(f"Sessão remota ativa (is_remote): {is_remote()}")
        print(f"Tipo da sessão: {type(spark).__module__}.{type(spark).__name__}")
        print(f"Versão no servidor: {spark.version}")

        df = spark.createDataFrame(
            [("Olá, Spark Connect!", 1), ("Sem SparkContext local", 2)],
            ["mensagem", "passo"],
        )
        df.show(truncate=False)

        try:
            _ = spark.sparkContext
        except Exception as exc:
            print("Tentativa de acessar spark.sparkContext no Connect:")
            print(f"  {type(exc).__name__}: {str(exc).splitlines()[0]}")
    finally:
        spark.stop()


if __name__ == "__main__":
    destino = sys.argv[1] if len(sys.argv) > 1 else "local[2]"
    testar_spark_connect(destino)
