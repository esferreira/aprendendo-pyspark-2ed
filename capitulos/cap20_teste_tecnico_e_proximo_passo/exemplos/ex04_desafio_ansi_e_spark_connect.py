"""Exemplo 4 do Cap. 20: Pegadinhas modernas de entrevista — ANSI (DIVIDE_BY_ZERO/try_divide) e Spark Connect."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao


_SCRIPT_CONNECT = """
import json
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.utils import is_remote

spark = SparkSession.builder.remote("local[2]").appName("cap20_ex04_connect").getOrCreate()
try:
    df = spark.createDataFrame([("SP", 100.0), ("SP", 50.0), ("RJ", 80.0)], schema=["uf", "valor"])
    resumo = {
        str(r["uf"]): float(r["total"])
        for r in df.groupBy("uf").agg(F.sum("valor").alias("total")).collect()
    }
    erro_rdd = ""
    try:
        _ = df.rdd.count()
    except Exception as exc:
        erro_rdd = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"
    print(json.dumps({"is_remote": bool(is_remote()), "resumo_connect": resumo, "erro_rdd": erro_rdd}))
finally:
    spark.stop()
"""


def demonstrar_ansi_e_connect(spark: SparkSession) -> dict[str, object]:
    """Prova DIVIDE_BY_ZERO sob ANSI vs try_divide/try_cast e testa Spark Connect em subprocesso."""
    df_div = spark.createDataFrame([(100.0, 4.0), (100.0, 0.0)], schema=["receita", "qtd"])

    erro_div_zero = ""
    try:
        df_div.select((F.col("receita") / F.col("qtd")).alias("ticket")).collect()
    except Exception as exc:
        erro_div_zero = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    tickets_seguros = [
        r["ticket"]
        for r in df_div.select(F.expr("try_divide(receita, qtd)").alias("ticket")).orderBy("qtd").collect()
    ]

    proc = subprocess.run(
        [sys.executable, "-c", _SCRIPT_CONNECT],
        capture_output=True,
        text=True,
        check=False,
        cwd=str(RAIZ_REPO),
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Subprocesso Connect falhou:\n{proc.stderr}")
    dados_connect = json.loads([ln.strip() for ln in proc.stdout.splitlines() if ln.strip().startswith("{")][-1])

    return {
        "erro_div_zero_ansi": erro_div_zero,
        "tickets_try_divide": tickets_seguros,
        "connect_is_remote": dados_connect["is_remote"],
        "connect_resumo": dados_connect["resumo_connect"],
        "connect_erro_rdd": dados_connect["erro_rdd"],
    }


def main() -> None:
    spark = criar_sessao("cap20_ex04_ansi_connect", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_ansi_e_connect(spark)
        print(f"Divisao por zero sob ANSI 4.3 : {res['erro_div_zero_ansi']}")
        print(f"Com try_divide(receita, qtd)  : {res['tickets_try_divide']}")
        print(f"Spark Connect DataFrame OK?   : {res['connect_is_remote']} -> {res['connect_resumo']}")
        print(f"Tentativa df.rdd no Connect   : {res['connect_erro_rdd']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
