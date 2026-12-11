"""Exemplo 1 do Cap. 10: benchmark justo entre expressao nativa, Arrow UDF, Pandas UDF e @udf."""

import math
from pathlib import Path
import platform
import statistics
import time

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
import pyspark.sql.types as T

from aprendendo_pyspark.diagnostico import plano_fisico
from aprendendo_pyspark.sessao import criar_sessao

ARQ_CVM_NOV = (
    Path(__file__).resolve().parents[3]
    / "dados"
    / "abertos"
    / "cvm_fundos"
    / "inf_diario_fi_202611.csv"
)


ESQUEMA_CVM = T.StructType(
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


def carregar_dados_benchmark(
    spark: SparkSession, caminho: Path | str | None = None
) -> DataFrame:
    """Carrega dados CVM em memoria ou gera amostra sintetizada se caminho nao informado e CSV ausente."""
    alvo = Path(caminho) if caminho is not None else ARQ_CVM_NOV
    if alvo.exists():
        return (
            spark.read.option("header", True)
            .option("sep", ";")
            .schema(ESQUEMA_CVM)
            .csv(str(alvo))
            .select("CAPTC_DIA", "RESG_DIA", "VL_PATRIM_LIQ")
        )

    # Fallback deterministico para ambientes de CI sem dados/abertos baixados
    return spark.range(0, 50_000).select(
        ((F.col("id") % 500) * 100.0).alias("CAPTC_DIA"),
        ((F.col("id") % 350) * 80.0).alias("RESG_DIA"),
        F.when(F.col("id") % 17 == 0, F.lit(0.0))
        .otherwise(((F.col("id") % 100) + 1) * 10_000.0)
        .alias("VL_PATRIM_LIQ"),
    )


def _taxa_fluxo_nativa() -> object:
    return F.when(
        F.col("VL_PATRIM_LIQ") > 0.0,
        F.bround(
            ((F.col("CAPTC_DIA") - F.col("RESG_DIA")) / F.col("VL_PATRIM_LIQ"))
            * 10000.0,
            4,
        ),
    ).otherwise(F.lit(0.0))


@F.arrow_udf(T.DoubleType())
def _taxa_fluxo_arrow(
    captc: pa.Array, resg: pa.Array, pl: pa.Array
) -> pa.Array:
    diff = pc.subtract(captc, resg)
    pl_pos = pc.greater(pl, 0.0)
    pl_seguro = pc.if_else(pl_pos, pl, 1.0)
    bps = pc.multiply(pc.divide(diff, pl_seguro), 10000.0)
    arredondado = pc.round(bps, 4)
    return pc.if_else(pl_pos, arredondado, 0.0)


@F.pandas_udf(T.DoubleType())
def _taxa_fluxo_pandas(
    captc: pd.Series, resg: pd.Series, pl: pd.Series
) -> pd.Series:
    pos = pl > 0.0
    res = np.where(pos, np.round(((captc - resg) / np.where(pos, pl, 1.0)) * 10000.0, 4), 0.0)
    return pd.Series(res, dtype="float64")


def _calc_taxa_fluxo(captc, resg, pl):
    if captc is None or resg is None or pl is None:
        return None
    if pl > 0.0:
        return round(((captc - resg) / pl) * 10000.0, 4)
    return 0.0


def _operador_plano(plano: str) -> str:
    if "ArrowEvalPython" in plano:
        return "ArrowEvalPython"
    if "BatchEvalPython" in plano:
        return "BatchEvalPython"
    return "JVM Catalyst"


def _duplicar_escalar(x):
    return x * 2.0 if x is not None else None


@F.arrow_udf(T.DoubleType())
def _harmonico_arrow(pl: pa.Array) -> pa.Array:
    base = pc.ln(pc.add(pc.abs(pl), 1.0))
    acumulado = pc.multiply(base, 0.0)
    for k in range(1, 15):
        kf = float(k)
        termo = pc.multiply(pc.sin(pc.multiply(base, kf)), pc.cos(pc.multiply(base, kf)))
        acumulado = pc.add(acumulado, termo)
    return acumulado


@F.pandas_udf(T.DoubleType())
def _harmonico_pandas(pl: pd.Series) -> pd.Series:
    base = np.log1p(np.abs(pl.to_numpy(dtype="float64")))
    acumulado = np.zeros_like(base)
    for k in range(1, 15):
        acumulado += np.sin(k * base) * np.cos(k * base)
    return pd.Series(acumulado, dtype="float64")


def _harmonico_escalar(x):
    if x is None:
        return None
    base = math.log1p(abs(x))
    acumulado = 0.0
    for k in range(1, 15):
        acumulado += math.sin(k * base) * math.cos(k * base)
    return acumulado


def medir_sonda_custo_fixo(
    spark: SparkSession,
    df_base: DataFrame | None = None,
    rodadas: int = 5,
) -> dict[str, object]:
    """Compara expressao nativa vs @udf(useArrow=True) em 4 linhas e na base completa."""
    dono_cache = df_base is None
    if dono_cache:
        df_grande = carregar_dados_benchmark(spark).select("VL_PATRIM_LIQ").repartition(4).cache()
        n_grande = df_grande.count()
    else:
        df_grande = df_base
        n_grande = df_grande.count()
    df_pequena = df_grande.limit(4).repartition(4).cache()
    n_pequena = df_pequena.count()

    udf_duplicar = F.udf(_duplicar_escalar, T.DoubleType(), useArrow=True)
    tempos: dict[str, list[float]] = {
        "4_nativa": [],
        "4_udf": [],
        "grande_nativa": [],
        "grande_udf": [],
    }
    casos = [
        ("4_nativa", df_pequena, lambda d: d.select((F.col("VL_PATRIM_LIQ") * 2.0).alias("v"))),
        ("4_udf", df_pequena, lambda d: d.select(udf_duplicar("VL_PATRIM_LIQ").alias("v"))),
        ("grande_nativa", df_grande, lambda d: d.select((F.col("VL_PATRIM_LIQ") * 2.0).alias("v"))),
        ("grande_udf", df_grande, lambda d: d.select(udf_duplicar("VL_PATRIM_LIQ").alias("v"))),
    ]
    try:
        for _, df_alvo, fn in casos:
            _ = fn(df_alvo).agg(F.sum("v")).collect()
        for _ in range(rodadas):
            for chave, df_alvo, fn in casos:
                t0 = time.perf_counter()
                _ = fn(df_alvo).agg(F.sum("v"), F.count("v")).collect()
                tempos[chave].append(time.perf_counter() - t0)
    finally:
        df_pequena.unpersist()
        if dono_cache:
            df_grande.unpersist()

    medianas = {k: statistics.median(v) for k, v in tempos.items()}
    return {
        "sistema": platform.system(),
        "linhas_pequena": n_pequena,
        "linhas_grande": n_grande,
        "medianas_segundos": medianas,
    }


def medir_vetorizada_vs_escalar(
    spark: SparkSession,
    df_base: DataFrame | None = None,
    rodadas: int = 5,
) -> dict[str, object]:
    """Compara calculo nao trivial (14 harmonicos trig) em @arrow_udf, @pandas_udf e @udf escalar."""
    dono_cache = df_base is None
    if dono_cache:
        df_mem = carregar_dados_benchmark(spark).select("VL_PATRIM_LIQ").repartition(4).cache()
    else:
        df_mem = df_base
    total_linhas = df_mem.count()
    udf_escalar = F.udf(_harmonico_escalar, T.DoubleType(), useArrow=True)

    variantes = [
        ("arrow_udf_cpp", lambda d: d.select(_harmonico_arrow("VL_PATRIM_LIQ").alias("v"))),
        ("pandas_udf_numpy", lambda d: d.select(_harmonico_pandas("VL_PATRIM_LIQ").alias("v"))),
        ("udf_loop_escalar", lambda d: d.select(udf_escalar("VL_PATRIM_LIQ").alias("v"))),
    ]
    tempos: dict[str, list[float]] = {nome: [] for nome, _ in variantes}
    somas: dict[str, float] = {}
    try:
        for nome, fn in variantes:
            val = fn(df_mem).agg(F.sum("v")).collect()[0][0]
            somas[nome] = round(float(val or 0.0), 2)
        for _ in range(rodadas):
            for nome, fn in variantes:
                t0 = time.perf_counter()
                _ = fn(df_mem).agg(F.sum("v"), F.count("v")).collect()
                tempos[nome].append(time.perf_counter() - t0)
    finally:
        if dono_cache:
            df_mem.unpersist()

    medianas = {nome: statistics.median(v) for nome, v in tempos.items()}
    return {
        "total_linhas": total_linhas,
        "medianas_segundos": medianas,
        "somas_verificacao": somas,
        "resultados_iguais": len(set(somas.values())) == 1,
    }


def executar_benchmark_extensoes(
    spark: SparkSession,
    df_base: DataFrame | None = None,
    rodadas: int = 5,
) -> dict[str, object]:
    """Executa 1 aquecimento + N rodadas alternadas e mede a mediana de 5 variantes."""
    dono_cache = df_base is None
    if dono_cache:
        df_mem = carregar_dados_benchmark(spark).repartition(4).cache()
    else:
        df_mem = df_base
    total_linhas = df_mem.count()

    orig_arrow = spark.conf.get("spark.sql.execution.pythonUDF.arrow.enabled")
    variantes = [
        ("nativa_catalyst", "true", lambda: lambda d: d.select(_taxa_fluxo_nativa().alias("v"))),
        ("arrow_udf", "true", lambda: lambda d: d.select(_taxa_fluxo_arrow("CAPTC_DIA", "RESG_DIA", "VL_PATRIM_LIQ").alias("v"))),
        ("pandas_udf", "true", lambda: lambda d: d.select(_taxa_fluxo_pandas("CAPTC_DIA", "RESG_DIA", "VL_PATRIM_LIQ").alias("v"))),
        (
            "udf_arrow_padrao_43",
            "true",
            lambda: (
                lambda udf_fn: (
                    lambda d: d.select(udf_fn("CAPTC_DIA", "RESG_DIA", "VL_PATRIM_LIQ").alias("v"))
                )
            )(F.udf(_calc_taxa_fluxo, T.DoubleType())),
        ),
        (
            "udf_pickle_legado",
            "false",
            lambda: (
                lambda udf_fn: (
                    lambda d: d.select(udf_fn("CAPTC_DIA", "RESG_DIA", "VL_PATRIM_LIQ").alias("v"))
                )
            )(F.udf(_calc_taxa_fluxo, T.DoubleType())),
        ),
    ]

    tempos: dict[str, list[float]] = {nome: [] for nome, _, _ in variantes}
    somas: dict[str, float] = {}
    operadores: dict[str, str] = {}

    try:
        # 1) Aquecimento + checagem de equivalencia e operador fisico real
        for nome, arrow_cfg, fabrica_expr in variantes:
            spark.conf.set("spark.sql.execution.pythonUDF.arrow.enabled", arrow_cfg)
            fn_expr = fabrica_expr()
            df_v = fn_expr(df_mem)
            operadores[nome] = _operador_plano(plano_fisico(df_v, modo="simple"))
            soma_val = df_v.agg(F.sum("v")).collect()[0][0]
            somas[nome] = round(float(soma_val or 0.0), 2)

        # 2) Rodadas alternadas: em cada rodada rodamos todas as variantes em ordem
        for _ in range(rodadas):
            for nome, arrow_cfg, fabrica_expr in variantes:
                spark.conf.set("spark.sql.execution.pythonUDF.arrow.enabled", arrow_cfg)
                fn_expr = fabrica_expr()
                t0 = time.perf_counter()
                _ = fn_expr(df_mem).agg(F.sum("v"), F.count("v")).collect()
                tempos[nome].append(time.perf_counter() - t0)
    finally:
        spark.conf.set("spark.sql.execution.pythonUDF.arrow.enabled", orig_arrow)
        if dono_cache:
            df_mem.unpersist()

    medianas = {nome: statistics.median(lista) for nome, lista in tempos.items()}
    base_nativa = medianas["nativa_catalyst"]
    fatores = {
        nome: round(med / base_nativa, 2) if base_nativa > 0 else 0.0
        for nome, med in medianas.items()
    }
    valores_soma = set(somas.values())
    resultados_iguais = len(valores_soma) == 1

    return {
        "total_linhas": total_linhas,
        "rodadas": rodadas,
        "operadores_plano": operadores,
        "tempos_segundos": tempos,
        "medianas_segundos": medianas,
        "fator_sobre_nativa": fatores,
        "somas_verificacao": somas,
        "resultados_iguais": resultados_iguais,
    }


def main() -> None:
    spark = criar_sessao("cap10_ex01_benchmark", master="local[4]")
    df_base = carregar_dados_benchmark(spark).repartition(4).cache()
    try:
        _ = df_base.count()
        print(f"=== Sonda 4 linhas vs base completa ({platform.system()}) ===")
        sonda = medir_sonda_custo_fixo(spark, df_base=df_base, rodadas=5)
        ms = sonda["medianas_segundos"]  # type: ignore[assignment]
        print(f"4 linhas       -> nativa: {ms['4_nativa']:.3f}s | @udf (Arrow): {ms['4_udf']:.3f}s")
        print(
            f"{sonda['linhas_grande']:,} linhas -> nativa: {ms['grande_nativa']:.3f}s | "
            f"@udf (Arrow): {ms['grande_udf']:.3f}s\n"
        )

        print(f"=== Benchmark 5 vias na base CVM ({platform.system()}) ===")
        res = executar_benchmark_extensoes(spark, df_base=df_base, rodadas=5)
        print(
            f"Linhas processadas (inf_diario_fi_202611.csv): {res['total_linhas']:,} | "
            f"Rodadas alternadas: {res['rodadas']} (1 aquecimento)"
        )
        print(f"Todas as 5 variantes produziram a mesma soma? {res['resultados_iguais']} | Somas: {res['somas_verificacao']}\n")
        print(f"{'Variante':<24} {'Operador':<18} {'Mediana (s)':>12} {'Fator vs Nativa':>18}")
        print("-" * 74)
        medianas = res["medianas_segundos"]  # type: ignore[assignment]
        fatores = res["fator_sobre_nativa"]  # type: ignore[assignment]
        operadores = res["operadores_plano"]  # type: ignore[assignment]
        for nome, med in medianas.items():
            print(f"{nome:<24} {operadores[nome]:<18} {med:>12.3f} {fatores[nome]:>17.2f}x")

        print(f"\n=== Calculo nao trivial (14 harmonicos trig, {platform.system()}) ===")
        vet = medir_vetorizada_vs_escalar(spark, df_base=df_base, rodadas=5)
        vm = vet["medianas_segundos"]  # type: ignore[assignment]
        print(f"Somas iguais? {vet['resultados_iguais']} | Somas: {vet['somas_verificacao']}")
        for nome, med in vm.items():
            print(f"  {nome:<20}: {med:.3f}s")
    finally:
        df_base.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
