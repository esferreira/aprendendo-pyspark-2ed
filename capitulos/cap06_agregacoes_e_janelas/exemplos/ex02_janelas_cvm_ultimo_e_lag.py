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
        .select("CNPJ_FUNDO_CLASSE", "ID_SUBCLASSE", "DT_COMPTC", "VL_QUOTA", "VL_PATRIM_LIQ")
        .withColumn("subclasse_chave", F.coalesce(F.col("ID_SUBCLASSE"), F.lit("")))
    )

    # Grao real do arquivo: uma linha por (CNPJ_FUNDO_CLASSE, subclasse_chave, DT_COMPTC)
    janela_cronologica = Window.partitionBy("CNPJ_FUNDO_CLASSE", "subclasse_chave").orderBy(
        "DT_COMPTC", "VL_QUOTA"
    )
    janela_mais_recente = Window.partitionBy("CNPJ_FUNDO_CLASSE", "subclasse_chave").orderBy(
        F.desc("DT_COMPTC"), F.desc("VL_PATRIM_LIQ"), F.asc("VL_QUOTA")
    )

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
            r["subclasse_chave"] or "-",
            str(r["DT_COMPTC"]),
            round(float(r["VL_QUOTA"]), 6),
            round(float(r["cota_anterior"]), 6),
            float(r["var_pct_dia"]),
        )
        for r in ultimos
    ]


def listar_subclasses_mesmo_fundo(
    spark: SparkSession, cnpj: str = "54.812.046/0001-34"
) -> list[tuple[object, ...]] | None:
    if not ARQ_CVM_NOV.exists():
        return None

    df = (
        spark.read.option("header", True)
        .option("sep", ";")
        .schema(ESQUEMA_INF)
        .csv(str(ARQ_CVM_NOV))
        .filter(F.col("CNPJ_FUNDO_CLASSE") == cnpj)
        .select("CNPJ_FUNDO_CLASSE", "ID_SUBCLASSE", "DT_COMPTC", "VL_QUOTA", "VL_PATRIM_LIQ")
        .withColumn("subclasse_chave", F.coalesce(F.col("ID_SUBCLASSE"), F.lit("")))
    )
    janela_cronologica = Window.partitionBy("CNPJ_FUNDO_CLASSE", "subclasse_chave").orderBy(
        "DT_COMPTC", "VL_QUOTA"
    )
    janela_mais_recente = Window.partitionBy("CNPJ_FUNDO_CLASSE", "subclasse_chave").orderBy(
        F.desc("DT_COMPTC"), F.desc("VL_PATRIM_LIQ"), F.asc("VL_QUOTA")
    )
    linhas = (
        df.withColumns(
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
        .filter(F.col("ordem_recencia") == 1)
        .orderBy("subclasse_chave")
        .collect()
    )
    return [
        (
            r["subclasse_chave"] or "-",
            str(r["DT_COMPTC"]),
            round(float(r["VL_QUOTA"]), 6),
            round(float(r["cota_anterior"]), 6) if r["cota_anterior"] is not None else None,
            float(r["var_pct_dia"]) if r["var_pct_dia"] is not None else None,
        )
        for r in linhas
    ]


if __name__ == "__main__":
    spark = criar_sessao("cap06_ex02_cvm_janelas", master="local[*]")
    try:
        linhas = ultimo_pregao_fundos_cvm(spark)
        if linhas is None:
            print("Arquivo CVM 202611 não encontrado. Rode: uv run python dados/baixar_dados.py")
        else:
            print("Top 5 séries (CNPJ + subclasse) por patrimônio na última data de 11/2026:")
            for cnpj, sub, dt, q_atual, q_ant, var_pct in linhas:
                print(
                    f"  {cnpj} | sub={sub} | {dt} | cota={q_atual:.6f} "
                    f"(ant={q_ant:.6f}) | var={var_pct:+.4f}%"
                )
            subs = listar_subclasses_mesmo_fundo(spark) or []
            print("\nMesmo CNPJ com 4 subclasses isoladas pela chave composta (54.812.046/0001-34):")
            for sub, dt, q_atual, q_ant, var_pct in subs:
                print(
                    f"  sub={sub} | {dt} | cota={q_atual:.6f} "
                    f"(ant={q_ant:.6f}) | var={var_pct:+.4f}%"
                )
    finally:
        spark.stop()
