"""Exemplo 02 do Capitulo 6: ultimo registro de cada fundo CVM e variacao com lag()."""

from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F, types as T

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


def ultimo_pregao_fundos_cvm(spark: SparkSession) -> list[tuple[object, ...]] | None:
    if not ARQ_CVM_NOV.exists():
        return None

    df = (
        spark.read.option("header", True)
        .option("sep", ";")
        .schema(ESQUEMA_INF)
        .csv(str(ARQ_CVM_NOV))
        .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_QUOTA", "VL_PATRIM_LIQ")
    )

    janela_cronologica = Window.partitionBy("CNPJ_FUNDO_CLASSE").orderBy("DT_COMPTC")
    janela_mais_recente = Window.partitionBy("CNPJ_FUNDO_CLASSE").orderBy(F.desc("DT_COMPTC"))

    df_com_lag = df.withColumns(
        {
            "cota_anterior": F.lag("VL_QUOTA", 1).over(janela_cronologica),
            "var_pct_dia": F.round(
                F.try_divide(
                    F.col("VL_QUOTA") - F.lag("VL_QUOTA", 1).over(janela_cronologica),
                    F.lag("VL_QUOTA", 1).over(janela_cronologica),
                )
                * 100.0,
                4,
            ),
            "ordem_recencia": F.row_number().over(janela_mais_recente),
        }
    )

    ultimos = (
        df_com_lag.filter((F.col("ordem_recencia") == 1) & F.col("var_pct_dia").isNotNull())
        .orderBy(F.desc("VL_PATRIM_LIQ"))
        .limit(5)
        .collect()
    )
    return [
        (
            r["CNPJ_FUNDO_CLASSE"],
            str(r["DT_COMPTC"]),
            round(float(r["VL_QUOTA"]), 6),
            round(float(r["cota_anterior"]), 6),
            float(r["var_pct_dia"]),
        )
        for r in ultimos
    ]


if __name__ == "__main__":
    spark = criar_sessao("cap06_ex02_cvm_janelas", master="local[*]")
    try:
        linhas = ultimo_pregao_fundos_cvm(spark)
        if linhas is None:
            print("Arquivo CVM 202611 não encontrado. Rode: uv run python dados/baixar_dados.py")
        else:
            print("Top 5 fundos por patrimônio na última data de 11/2026 (com variação diária):")
            for cnpj, dt, q_atual, q_ant, var_pct in linhas:
                print(f"  {cnpj} | {dt} | cota={q_atual:.6f} (ant={q_ant:.6f}) | var={var_pct:+.4f}%")
    finally:
        spark.stop()
