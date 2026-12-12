"""Demonstracao reproduzivel de tres erros comuns do Apendice C no Apache Spark 4.3.0."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import threading

RAIZ_REPO = Path(__file__).resolve().parents[1]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao


_SCRIPT_MAX_RESULT_SIZE = """
import json
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.master("local[2]")
    .appName("apendice_c_max_result_size")
    .config("spark.driver.maxResultSize", "1k")
    .getOrCreate()
)
try:
    erro = ""
    try:
        spark.range(0, 5000).withColumn("txt", F.lit("x" * 100)).collect()
    except Exception as exc:
        linhas = str(exc).splitlines()
        trechos = [ln.strip() for ln in linhas if "maxResultSize" in ln]
        erro = f"{type(exc).__name__}: {trechos[0] if trechos else linhas[0]}"
    print(json.dumps({"driver_max_result_size": erro}))
finally:
    spark.stop()
"""


def demonstrar_erros_apendice_c(spark: SparkSession) -> dict[str, str]:
    """Reproduz e captura a linha principal de tres erros tratados no Apendice C."""
    df = spark.createDataFrame([(1, "A")], ["id", "nome"])

    erro_coluna = ""
    try:
        df.select("valor_inexistente").collect()
    except Exception as exc:
        erro_coluna = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    trava = threading.Lock()
    erro_pickling = ""
    try:
        udf_ruim = F.udf(lambda x: 1 if trava else 0)
        df.select(udf_ruim(F.col("id"))).collect()
    except Exception as exc:
        erro_pickling = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    proc = subprocess.run(
        [sys.executable, "-c", _SCRIPT_MAX_RESULT_SIZE],
        capture_output=True,
        text=True,
        check=False,
        cwd=str(RAIZ_REPO),
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Subprocesso maxResultSize falhou:\n{proc.stderr}")
    dados_sub = json.loads([ln.strip() for ln in proc.stdout.splitlines() if ln.strip().startswith("{")][-1])

    return {
        "unresolved_column": erro_coluna,
        "udf_pickling": erro_pickling,
        "driver_max_result_size": str(dados_sub["driver_max_result_size"]),
    }


def main() -> None:
    spark = criar_sessao("apendice_c_erros", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_erros_apendice_c(spark)
        print(f"1) UNRESOLVED_COLUMN : {res['unresolved_column']}")
        print(f"2) PicklingError UDF : {res['udf_pickling']}")
        print(f"3) maxResultSize 1k  : {res['driver_max_result_size']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
