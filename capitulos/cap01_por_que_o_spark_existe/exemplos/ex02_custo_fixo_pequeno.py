"""Exemplo 02 do Capitulo 1: custo fixo do Spark em base pequena (~0,9 MB) sob condicoes justas."""

from pathlib import Path
import statistics
import time

import duckdb
import pandas as pd
import polars as pl
from pyspark.sql import SparkSession, functions as F, types as T

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_PEQUENO = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)

ESQUEMA_PEDIDOS = T.StructType(
    [
        T.StructField("id_pedido", T.StringType(), True),
        T.StructField("data_pedido", T.DateType(), True),
        T.StructField("id_cliente", T.StringType(), True),
        T.StructField("regiao", T.StringType(), True),
        T.StructField("categoria", T.StringType(), True),
        T.StructField("quantidade", T.IntegerType(), True),
        T.StructField("preco_unitario", T.DoubleType(), True),
        T.StructField("status", T.StringType(), True),
    ]
)


def comparar_base_pequena(
    spark: SparkSession, repeticoes: int = 5
) -> dict[str, object]:
    csv_str = str(CAMINHO_PEQUENO).replace("\\", "/")

    def run_duckdb() -> list[tuple[str, int]]:
        con = duckdb.connect()
        try:
            rows = con.execute(
                f"""
                SELECT regiao, COUNT(*) AS qtd
                FROM read_csv('{csv_str}', header=true)
                WHERE status = 'entregue'
                GROUP BY regiao
                ORDER BY regiao
                """
            ).fetchall()
            return [(str(r[0]), int(r[1])) for r in rows]
        finally:
            con.close()

    def run_polars() -> list[tuple[str, int]]:
        res = (
            pl.scan_csv(CAMINHO_PEQUENO)
            .filter(pl.col("status") == "entregue")
            .group_by("regiao")
            .agg(pl.len().alias("qtd"))
            .sort("regiao")
            .collect()
        )
        return [(str(r[0]), int(r[1])) for r in res.iter_rows()]

    def run_pandas() -> list[tuple[str, int]]:
        df = pd.read_csv(CAMINHO_PEQUENO)
        s = df[df["status"] == "entregue"].groupby("regiao")["id_pedido"].count().sort_index()
        return [(str(idx), int(val)) for idx, val in s.items()]

    def run_pyspark() -> list[tuple[str, int]]:
        df = spark.read.option("header", True).schema(ESQUEMA_PEDIDOS).csv(str(CAMINHO_PEQUENO))
        rows = df.filter(F.col("status") == "entregue").groupBy("regiao").count().orderBy("regiao").collect()
        return [(str(r["regiao"]), int(r["count"])) for r in rows]

    motores = {
        "duckdb": run_duckdb,
        "polars": run_polars,
        "pandas": run_pandas,
        "pyspark": run_pyspark,
    }
    saidas = {k: fn() for k, fn in motores.items()}
    base = next(iter(saidas.values()))
    resultados_batem = all(v == base for v in saidas.values())

    nomes = list(motores.keys())
    tempos: dict[str, list[float]] = {k: [] for k in nomes}
    for rodada in range(repeticoes):
        ordem = nomes[rodada % len(nomes) :] + nomes[: rodada % len(nomes)]
        for nome in ordem:
            t0 = time.perf_counter()
            _ = motores[nome]()
            tempos[nome].append(round(time.perf_counter() - t0, 4))

    return {
        "resultados_batem": resultados_batem,
        "resumo": base,
        "tempos": tempos,
        "medianas_s": {k: round(statistics.median(v), 4) for k, v in tempos.items()},
    }


if __name__ == "__main__":
    spark = criar_sessao("cap01_ex02_base_pequena", master="local[*]")
    try:
        res = comparar_base_pequena(spark, repeticoes=5)
        print("Base pequena: pedidos_varejo.csv (15.000 linhas, ~0,9 MB)")
        print(f"Conferência entre todos os motores (resultados idênticos): {res['resultados_batem']}")
        for motor, med in sorted(res["medianas_s"].items(), key=lambda x: x[1]):
            print(f"  {motor:<8} -> mediana={med:.4f} s | rodadas={res['tempos'][motor]}")
    finally:
        spark.stop()
