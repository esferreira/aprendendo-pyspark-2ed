"""Exemplo 02 do Capitulo 1: custo fixo do Spark em base pequena (~0,9 MB)."""

from pathlib import Path
import statistics
import time

import duckdb
import pandas as pd
import polars as pl
from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_PEQUENO = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def comparar_base_pequena(
    spark: SparkSession, repeticoes: int = 5
) -> dict[str, object]:
    csv_str = str(CAMINHO_PEQUENO).replace("\\", "/")

    def run_duckdb() -> int:
        con = duckdb.connect()
        try:
            return len(
                con.execute(
                    f"""
                    SELECT regiao, COUNT(*) AS qtd
                    FROM read_csv('{csv_str}', header=true)
                    WHERE status = 'entregue'
                    GROUP BY regiao
                    """
                ).fetchall()
            )
        finally:
            con.close()

    def run_polars() -> int:
        return (
            pl.scan_csv(CAMINHO_PEQUENO)
            .filter(pl.col("status") == "entregue")
            .group_by("regiao")
            .agg(pl.len().alias("qtd"))
            .collect()
            .height
        )

    def run_pandas() -> int:
        df = pd.read_csv(CAMINHO_PEQUENO)
        return len(df[df["status"] == "entregue"].groupby("regiao")["id_pedido"].count())

    def run_pyspark() -> int:
        df = spark.read.option("header", True).option("inferSchema", True).csv(str(CAMINHO_PEQUENO))
        return len(df.filter(F.col("status") == "entregue").groupBy("regiao").count().collect())

    motores = {
        "duckdb": run_duckdb,
        "polars": run_polars,
        "pandas": run_pandas,
        "pyspark": run_pyspark,
    }
    for fn in motores.values():
        fn()

    nomes = list(motores.keys())
    tempos: dict[str, list[float]] = {k: [] for k in nomes}
    for rodada in range(repeticoes):
        ordem = nomes[rodada % len(nomes) :] + nomes[: rodada % len(nomes)]
        for nome in ordem:
            t0 = time.perf_counter()
            _ = motores[nome]()
            tempos[nome].append(round(time.perf_counter() - t0, 4))

    return {
        "tempos": tempos,
        "medianas_s": {k: round(statistics.median(v), 4) for k, v in tempos.items()},
    }


if __name__ == "__main__":
    spark = criar_sessao("cap01_ex02_base_pequena")
    res = comparar_base_pequena(spark, repeticoes=5)
    print("Base pequena: pedidos_varejo.csv (15.000 linhas, ~0,9 MB)")
    for motor, med in sorted(res["medianas_s"].items(), key=lambda x: x[1]):
        print(f"  {motor:<8} -> mediana={med:.4f} s | rodadas={res['tempos'][motor]}")
    spark.stop()
