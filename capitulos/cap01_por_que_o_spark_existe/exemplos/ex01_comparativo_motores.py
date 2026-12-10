"""Exemplo 01 do Capitulo 1: benchmark justo (aquecimento + mediana) entre motores."""

from pathlib import Path
import statistics
import time

import duckdb
import pandas as pd
import polars as pl
from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao

PASTA_CVM = (
    Path(__file__).resolve().parents[3] / "dados" / "abertos" / "cvm_fundos"
)


def _rodar_duckdb(padrao_csv: str) -> int:
    con = duckdb.connect()
    try:
        res = con.execute(
            f"""
            SELECT DT_COMPTC, COUNT(*) AS qtd, SUM(CAPTC_DIA) AS cap
            FROM read_csv('{padrao_csv}', delim=';', header=true, ignore_errors=true)
            WHERE VL_PATRIM_LIQ > 0
            GROUP BY DT_COMPTC
            ORDER BY DT_COMPTC DESC
            LIMIT 5
            """
        ).fetchall()
        return len(res)
    finally:
        con.close()


def _rodar_polars(padrao_csv: str) -> int:
    res = (
        pl.scan_csv(padrao_csv, separator=";", ignore_errors=True)
        .filter(pl.col("VL_PATRIM_LIQ") > 0)
        .group_by("DT_COMPTC")
        .agg(
            pl.len().alias("qtd"),
            pl.col("CAPTC_DIA").sum().alias("cap"),
        )
        .sort("DT_COMPTC", descending=True)
        .limit(5)
        .collect()
    )
    return res.height


def _rodar_pandas(arquivos: list[Path]) -> int:
    frames = [
        pd.read_csv(
            p,
            sep=";",
            usecols=["DT_COMPTC", "VL_PATRIM_LIQ", "CAPTC_DIA"],
        )
        for p in arquivos
    ]
    df = pd.concat(frames, ignore_index=True)
    df = df[df["VL_PATRIM_LIQ"] > 0]
    res = (
        df.groupby("DT_COMPTC", as_index=False)
        .agg(qtd=("DT_COMPTC", "count"), cap=("CAPTC_DIA", "sum"))
        .sort_values("DT_COMPTC", ascending=False)
        .head(5)
    )
    return len(res)


def _rodar_pyspark(spark: SparkSession, caminhos: list[str]) -> int:
    df = (
        spark.read.option("header", True)
        .option("sep", ";")
        .option("inferSchema", True)
        .csv(caminhos)
    )
    res = (
        df.filter(F.col("VL_PATRIM_LIQ") > 0)
        .groupBy("DT_COMPTC")
        .agg(F.count("*").alias("qtd"), F.sum("CAPTC_DIA").alias("cap"))
        .orderBy(F.desc("DT_COMPTC"))
        .limit(5)
        .collect()
    )
    return len(res)


def comparar_motores(
    spark: SparkSession, repeticoes: int = 5
) -> dict[str, object] | None:
    arquivos = sorted(PASTA_CVM.glob("inf_diario_fi_*.csv"))
    if not arquivos:
        return None

    padrao_glob = str(PASTA_CVM / "inf_diario_fi_*.csv").replace("\\", "/")
    caminhos = [str(p) for p in arquivos]

    motores = {
        "duckdb": lambda: _rodar_duckdb(padrao_glob),
        "polars": lambda: _rodar_polars(padrao_glob),
        "pandas": lambda: _rodar_pandas(arquivos),
        "pyspark": lambda: _rodar_pyspark(spark, caminhos),
    }

    # Aquecimento descartado para evitar viés de cache/JVM fria.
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

    medianas = {nome: round(statistics.median(lista), 4) for nome, lista in tempos.items()}
    return {
        "arquivos": [p.name for p in arquivos],
        "tempos": tempos,
        "medianas_s": medianas,
    }


if __name__ == "__main__":
    spark = criar_sessao("cap01_ex01_comparativo")
    res = comparar_motores(spark, repeticoes=5)
    if res is None:
        print("Execute primeiro: uv run python dados/baixar_dados.py")
    else:
        print(f"Arquivos CVM lidos: {', '.join(res['arquivos'])}")
        for motor, med in sorted(res["medianas_s"].items(), key=lambda x: x[1]):
            print(f"  {motor:<8} -> mediana={med:.4f} s | rodadas={res['tempos'][motor]}")
    spark.stop()
