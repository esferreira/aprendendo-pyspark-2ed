"""Exemplo 05 do Capitulo 6 (Desconfie da IA): grao incompleto vs mesma pergunta em duas abordagens."""

from pathlib import Path
import statistics
import time

from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T

from aprendendo_pyspark.sessao import criar_sessao

ARQ_CVM_NOV = (
    Path(__file__).resolve().parents[3]
    / "dados"
    / "abertos"
    / "cvm_fundos"
    / "inf_diario_fi_202611.csv"
)

ESQUEMA_INF = T.StructType(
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


def preparar_com_chave_subclasse(df: DataFrame) -> DataFrame:
    return df.withColumn("subclasse_chave", F.coalesce(F.col("ID_SUBCLASSE"), F.lit("")))


def via_window_ia_sem_subclasse(df: DataFrame) -> DataFrame:
    """Erro comum de IA: ignora ID_SUBCLASSE na particao e descarta subclasses ao acaso."""
    janela = Window.partitionBy("CNPJ_FUNDO_CLASSE").orderBy(F.desc("DT_COMPTC"))
    return (
        df.withColumn("rn", F.row_number().over(janela))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )


def via_self_join_mesmo_grao(df: DataFrame) -> DataFrame:
    """Abordagem 1 (2 leituras/estagios + join) na chave composta real da serie."""
    df_prep = preparar_com_chave_subclasse(df)
    df_max = df_prep.groupBy("CNPJ_FUNDO_CLASSE", "subclasse_chave").agg(
        F.max("DT_COMPTC").alias("DT_COMPTC")
    )
    return df_prep.join(
        df_max, on=["CNPJ_FUNDO_CLASSE", "subclasse_chave", "DT_COMPTC"], how="inner"
    )


def via_window_deterministica(df: DataFrame) -> DataFrame:
    """Abordagem 2 (1 leitura + Window) na chave composta real e com desempate deterministico."""
    df_prep = preparar_com_chave_subclasse(df)
    janela = Window.partitionBy("CNPJ_FUNDO_CLASSE", "subclasse_chave").orderBy(
        F.desc("DT_COMPTC"), F.desc("VL_PATRIM_LIQ"), F.asc("VL_QUOTA")
    )
    return (
        df_prep.withColumn("rn", F.row_number().over(janela))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )


def comparar_abordagens_ultimo_registro(
    spark: SparkSession, repeticoes: int = 5
) -> dict[str, object] | None:
    if not ARQ_CVM_NOV.exists():
        return None

    df = (
        spark.read.option("header", True)
        .option("sep", ";")
        .schema(ESQUEMA_INF)
        .csv(str(ARQ_CVM_NOV))
        .select("CNPJ_FUNDO_CLASSE", "ID_SUBCLASSE", "DT_COMPTC", "VL_QUOTA", "VL_PATRIM_LIQ")
    )

    qtd_ia_sem_subclasse = via_window_ia_sem_subclasse(df).count()
    qtd_join = via_self_join_mesmo_grao(df).count()
    qtd_win = via_window_deterministica(df).count()

    t_join: list[float] = []
    t_win: list[float] = []
    for i in range(repeticoes):
        if i % 2 == 0:
            t0 = time.perf_counter(); via_self_join_mesmo_grao(df).count(); t_join.append(round(time.perf_counter() - t0, 4))
            t0 = time.perf_counter(); via_window_deterministica(df).count(); t_win.append(round(time.perf_counter() - t0, 4))
        else:
            t0 = time.perf_counter(); via_window_deterministica(df).count(); t_win.append(round(time.perf_counter() - t0, 4))
            t0 = time.perf_counter(); via_self_join_mesmo_grao(df).count(); t_join.append(round(time.perf_counter() - t0, 4))

    return {
        "qtd_ia_sem_subclasse": qtd_ia_sem_subclasse,
        "qtd_join": qtd_join,
        "qtd_window": qtd_win,
        "tempos_join": t_join,
        "tempos_window": t_win,
        "mediana_join_s": round(statistics.median(t_join), 4),
        "mediana_window_s": round(statistics.median(t_win), 4),
    }


if __name__ == "__main__":
    spark = criar_sessao("cap06_ex05_ia_vs_window", master="local[*]")
    try:
        res = comparar_abordagens_ultimo_registro(spark, repeticoes=5)
        if res is None:
            print("Arquivo CVM 202611 não encontrado. Rode: uv run python dados/baixar_dados.py")
        else:
            print(
                f"IA sem subclasse (perde 473 séries!): {res['qtd_ia_sem_subclasse']} linhas"
            )
            print(
                f"Mesma pergunta (chave CNPJ+subclasse) -> self-join: {res['qtd_join']} | "
                f"Window determinística: {res['qtd_window']}"
            )
            print(f"Mediana self-join (2 leituras + join): {res['mediana_join_s']:.4f} s | {res['tempos_join']}")
            print(f"Mediana Window (1 leitura + rank):     {res['mediana_window_s']:.4f} s | {res['tempos_window']}")
    finally:
        spark.stop()
