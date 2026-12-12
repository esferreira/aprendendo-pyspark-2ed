"""Exemplo 2 do Cap. 16: Spark Connect e restricoes equivalentes ao Serverless Databricks."""

from __future__ import annotations

import os
from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
from pyspark.sql.utils import is_remote

from capitulos.cap16_pyspark_no_databricks.exemplos._comum_cap16 import (
    enriquecer_e_resumir_pedidos,
    gerar_pedidos_cap16,
)


def demonstrar_spark_connect_e_serverless(endereco: str = "local[2]") -> dict[str, object]:
    """Abre sessao via Spark Connect e reproduz limites de RDD/SparkContext do Serverless."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = SparkSession.builder.appName("cap16_ex02_connect").remote(endereco).getOrCreate()
    try:
        remota = bool(is_remote())
        tipo_sessao = f"{type(spark).__module__}.{type(spark).__name__}"
        df = gerar_pedidos_cap16(spark)
        resumo = [
            {
                "categoria": r["categoria"],
                "qtd_pedidos": int(r["qtd_pedidos"]),
                "receita_liquida": float(r["receita_liquida"]),
            }
            for r in enriquecer_e_resumir_pedidos(df).collect()
        ]

        erro_sc = ""
        try:
            _ = spark.sparkContext
        except Exception as exc:
            erro_sc = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

        erro_rdd = ""
        try:
            _ = df.rdd
        except Exception as exc:
            erro_rdd = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

        return {
            "is_remote": remota,
            "tipo_sessao": tipo_sessao,
            "versao_spark": spark.version,
            "resumo": resumo,
            "erro_spark_context": erro_sc,
            "erro_df_rdd": erro_rdd,
        }
    finally:
        spark.stop()


def main() -> None:
    res = demonstrar_spark_connect_e_serverless()
    print(f"Sessao remota (is_remote) : {res['is_remote']}")
    print(f"Classe da SparkSession    : {res['tipo_sessao']}")
    print(f"Versao no servidor        : {res['versao_spark']}")
    print(f"DataFrame API via Connect : {res['resumo']}")
    print(f"Acesso spark.sparkContext : {res['erro_spark_context']}")
    print(f"Acesso df.rdd             : {res['erro_df_rdd']}")


if __name__ == "__main__":
    main()
