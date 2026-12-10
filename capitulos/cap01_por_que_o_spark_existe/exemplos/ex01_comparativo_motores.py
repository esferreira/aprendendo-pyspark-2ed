"""Exemplo 01 do Capitulo 1: benchmark justo (mesmas condicoes e conferencia de resultado)."""

from pathlib import Path
import shutil
import statistics
import tempfile
import time

import duckdb
import pandas as pd
import polars as pl
from pyspark.sql import SparkSession, functions as F, types as T

from aprendendo_pyspark.sessao import criar_sessao

PASTA_CVM = (
    Path(__file__).resolve().parents[3] / "dados" / "abertos" / "cvm_fundos"
)

ESQUEMA_INF_DIARIO = T.StructType(
    [
        T.StructField("TP_FUNDO_CLASSE", T.StringType(), True),
        T.StructField("CNPJ_FUNDO_CLASSE", T.StringType(), True),
        T.StructField("ID_SUBCLASSE", T.StringType(), True),
        T.StructField("DT_COMPTC", T.DateType(), True),
        T.StructField("VL_TOTAL", T.DoubleType(), True),
        T.StructField("VL_QUOTA", T.DoubleType(), True),
        T.StructField("VL_PATRIM_LIQ", T.DoubleType(), True),
        T.StructField("CAPTC_DIA", T.DoubleType(), True),
        T.StructField("RESG_DIA", T.DoubleType(), True),
        T.StructField("NR_COTST", T.LongType(), True),
    ]
)


def _rodar_duckdb(padrao_csv: str) -> list[tuple[str, int, float]]:
    con = duckdb.connect()
    try:
        rows = con.execute(
            f"""
            SELECT CAST(DT_COMPTC AS VARCHAR) AS dt, COUNT(*) AS qtd, ROUND(SUM(CAPTC_DIA), 2) AS cap
            FROM read_csv('{padrao_csv}', delim=';', header=true)
            WHERE VL_PATRIM_LIQ > 0
            GROUP BY DT_COMPTC
            ORDER BY DT_COMPTC DESC
            LIMIT 5
            """
        ).fetchall()
        return [(str(r[0]), int(r[1]), float(r[2])) for r in rows]
    finally:
        con.close()


def _rodar_polars(padrao_csv: str) -> list[tuple[str, int, float]]:
    res = (
        pl.scan_csv(padrao_csv, separator=";", try_parse_dates=True)
        .filter(pl.col("VL_PATRIM_LIQ") > 0)
        .group_by("DT_COMPTC")
        .agg(
            pl.len().alias("qtd"),
            pl.col("CAPTC_DIA").sum().round(2).alias("cap"),
        )
        .sort("DT_COMPTC", descending=True)
        .limit(5)
        .collect()
    )
    return [(str(r[0]), int(r[1]), float(r[2])) for r in res.iter_rows()]


def _rodar_pandas(arquivos: list[Path]) -> list[tuple[str, int, float]]:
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
    return [(str(r.DT_COMPTC), int(r.qtd), round(float(r.cap), 2)) for r in res.itertuples(index=False)]


def _rodar_pyspark_justo(spark: SparkSession, caminhos: list[str]) -> list[tuple[str, int, float]]:
    df = (
        spark.read.option("header", True)
        .option("sep", ";")
        .schema(ESQUEMA_INF_DIARIO)
        .csv(caminhos)
    )
    rows = (
        df.filter(F.col("VL_PATRIM_LIQ") > 0)
        .groupBy("DT_COMPTC")
        .agg(F.count("*").alias("qtd"), F.round(F.sum("CAPTC_DIA"), 2).alias("cap"))
        .orderBy(F.desc("DT_COMPTC"))
        .limit(5)
        .collect()
    )
    return [(str(r["DT_COMPTC"]), int(r["qtd"]), float(r["cap"])) for r in rows]


def _rodar_pyspark_parquet(spark: SparkSession, pasta_parquet: str) -> list[tuple[str, int, float]]:
    df = spark.read.parquet(pasta_parquet)
    rows = (
        df.filter(F.col("VL_PATRIM_LIQ") > 0)
        .groupBy("DT_COMPTC")
        .agg(F.count("*").alias("qtd"), F.round(F.sum("CAPTC_DIA"), 2).alias("cap"))
        .orderBy(F.desc("DT_COMPTC"))
        .limit(5)
        .collect()
    )
    return [(str(r["DT_COMPTC"]), int(r["qtd"]), float(r["cap"])) for r in rows]


def _resultados_iguais(
    resultados: dict[str, list[tuple[str, int, float]]],
) -> bool:
    base = next(iter(resultados.values()))
    for linhas in resultados.values():
        if len(linhas) != len(base):
            return False
        for (d1, q1, c1), (d2, q2, c2) in zip(base, linhas):
            if d1 != d2 or q1 != q2 or abs(c1 - c2) > 0.05:
                return False
    return True


def comparar_motores(
    spark_justo: SparkSession,
    spark_ingenuo: SparkSession | None = None,
    repeticoes: int = 5,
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
        "pyspark_justo": lambda: _rodar_pyspark_justo(spark_justo, caminhos),
    }

    # Aquecimento descartado + verificacao de igualdade exata dos resultados.
    saidas = {nome: fn() for nome, fn in motores.items()}
    resultados_batem = _resultados_iguais(saidas)

    nomes = list(motores.keys())
    tempos: dict[str, list[float]] = {k: [] for k in nomes}

    for rodada in range(repeticoes):
        ordem = nomes[rodada % len(nomes) :] + nomes[: rodada % len(nomes)]
        for nome in ordem:
            t0 = time.perf_counter()
            _ = motores[nome]()
            tempos[nome].append(round(time.perf_counter() - t0, 4))

    medianas = {nome: round(statistics.median(lista), 4) for nome, lista in tempos.items()}

    # Cenario complementar: Spark lendo Parquet (gerado por DuckDB em pasta temporaria) vs modo ingenuo.
    mediana_parquet = None
    pasta_tmp = Path(tempfile.mkdtemp(prefix="cap01_pq_"))
    try:
        arq_pq = pasta_tmp / "cvm.parquet"
        con = duckdb.connect()
        try:
            con.execute(
                f"COPY (SELECT * FROM read_csv('{padrao_glob}', delim=';', header=true)) TO '{str(arq_pq).replace(chr(92), '/')}' (FORMAT PARQUET)"
            )
        finally:
            con.close()
        _ = _rodar_pyspark_parquet(spark_justo, str(arq_pq))
        t_pq = []
        for _ in range(repeticoes):
            t0 = time.perf_counter()
            _ = _rodar_pyspark_parquet(spark_justo, str(arq_pq))
            t_pq.append(round(time.perf_counter() - t0, 4))
        mediana_parquet = round(statistics.median(t_pq), 4)
    except Exception:
        mediana_parquet = None
    finally:
        shutil.rmtree(pasta_tmp, ignore_errors=True)

    mediana_ingenuo = None
    if spark_ingenuo is not None:
        def _rodar_ingenuo():
            df = spark_ingenuo.read.option("header", True).option("sep", ";").option("inferSchema", True).csv(caminhos)
            return df.filter(F.col("VL_PATRIM_LIQ") > 0).groupBy("DT_COMPTC").agg(F.count("*").alias("qtd"), F.round(F.sum("CAPTC_DIA"), 2).alias("cap")).orderBy(F.desc("DT_COMPTC")).limit(5).collect()
        _ = _rodar_ingenuo()
        t_ing = []
        for _ in range(repeticoes):
            t0 = time.perf_counter()
            _ = _rodar_ingenuo()
            t_ing.append(round(time.perf_counter() - t0, 4))
        mediana_ingenuo = round(statistics.median(t_ing), 4)

    return {
        "arquivos": [p.name for p in arquivos],
        "resultados_batem": resultados_batem,
        "amostra_conferencia": saidas["pyspark_justo"],
        "tempos": tempos,
        "medianas_s": medianas,
        "mediana_pyspark_parquet_s": mediana_parquet,
        "mediana_pyspark_ingenuo_s": mediana_ingenuo,
    }


if __name__ == "__main__":
    spark_justo = criar_sessao("cap01_ex01_justo", master="local[*]")
    try:
        res = comparar_motores(spark_justo, spark_ingenuo=None, repeticoes=5)
        if res is None:
            print("Execute primeiro: uv run python dados/baixar_dados.py")
            spark_justo.stop()
        else:
            print(f"Arquivos CVM lidos: {', '.join(res['arquivos'])}")
            print(f"Conferência entre todos os motores (resultados idênticos): {res['resultados_batem']}")
            print(f"Top 5 datas conferidas: {res['amostra_conferencia']}")
            for motor, med in sorted(res["medianas_s"].items(), key=lambda x: x[1]):
                print(f"  {motor:<14} -> mediana={med:.4f} s | rodadas={res['tempos'][motor]}")
            if res["mediana_pyspark_parquet_s"] is not None:
                print(f"  pyspark_pq     -> mediana={res['mediana_pyspark_parquet_s']:.4f} s (mesma consulta em Parquet local)")
            spark_justo.stop()

            # Medicao complementar isolada com local[2] + inferSchema=True ("como a maioria escreve")
            spark_ingenuo = criar_sessao("cap01_ex01_ingenuo", master="local[2]")
            try:
                caminhos = [str(p) for p in sorted(PASTA_CVM.glob("inf_diario_fi_*.csv"))]
                def _ing():
                    return (
                        spark_ingenuo.read.option("header", True)
                        .option("sep", ";")
                        .option("inferSchema", True)
                        .csv(caminhos)
                        .filter(F.col("VL_PATRIM_LIQ") > 0)
                        .groupBy("DT_COMPTC")
                        .agg(F.count("*").alias("qtd"), F.round(F.sum("CAPTC_DIA"), 2).alias("cap"))
                        .orderBy(F.desc("DT_COMPTC"))
                        .limit(5)
                        .collect()
                    )
                _ = _ing()
                t_ing = []
                for _ in range(5):
                    t0 = time.perf_counter(); _ = _ing(); t_ing.append(round(time.perf_counter() - t0, 4))
                print(f"  pyspark_ingenuo (local[2] + inferSchema=True) -> mediana={statistics.median(t_ing):.4f} s | rodadas={t_ing}")
            finally:
                spark_ingenuo.stop()
    except Exception:
        spark_justo.stop()
        raise
