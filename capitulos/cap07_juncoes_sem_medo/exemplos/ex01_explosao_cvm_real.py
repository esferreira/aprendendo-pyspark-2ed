"""Exemplo 01 do Capitulo 7: cruzamento real inf_diario_fi_202611 x cad_fi e auditoria de explosao."""

from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F, types as T

from aprendendo_pyspark.sessao import criar_sessao

PASTA_CVM = (
    Path(__file__).resolve().parents[3] / "dados" / "abertos" / "cvm_fundos"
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


def auditar_join_cvm(spark: SparkSession) -> dict[str, object] | None:
    arq_inf = PASTA_CVM / "inf_diario_fi_202611.csv"
    arq_cad = PASTA_CVM / "cad_fi.csv"
    if not arq_inf.exists() or not arq_cad.exists():
        return None

    df_inf = (
        spark.read.option("header", True)
        .option("sep", ";")
        .schema(ESQUEMA_INF)
        .csv(str(arq_inf))
        .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ")
    )
    df_cad = (
        spark.read.option("header", True)
        .option("sep", ";")
        .option("encoding", "ISO-8859-1")
        .csv(str(arq_cad))
        .select("CNPJ_FUNDO", "DENOM_SOCIAL", "CLASSE", "DT_REG", "SIT")
    )

    qtd_inf = df_inf.count()
    qtd_cad = df_cad.count()
    cnpjs_distintos_cad = df_cad.select("CNPJ_FUNDO").distinct().count()

    # 1. Cruzamento ingenuo direto (explode porque cad_fi tem CNPJs repetidos em registros historicos)
    df_left_bruto = df_inf.join(
        df_cad, df_inf["CNPJ_FUNDO_CLASSE"] == df_cad["CNPJ_FUNDO"], how="left"
    )
    qtd_left_bruto = df_left_bruto.count()
    qtd_inner_bruto = df_inf.join(
        df_cad, df_inf["CNPJ_FUNDO_CLASSE"] == df_cad["CNPJ_FUNDO"], how="inner"
    ).count()
    qtd_sem_match = df_inf.join(
        df_cad, df_inf["CNPJ_FUNDO_CLASSE"] == df_cad["CNPJ_FUNDO"], how="left_anti"
    ).count()

    soma_original = df_inf.agg(F.sum("VL_PATRIM_LIQ")).collect()[0][0]
    soma_explodida = df_left_bruto.agg(F.sum("VL_PATRIM_LIQ")).collect()[0][0]

    # 2. Cruzamento seguro: deduplicar cad_fi para exatamente 1 linha por CNPJ_FUNDO
    janela = Window.partitionBy("CNPJ_FUNDO").orderBy(F.desc_nulls_last("DT_REG"))
    df_cad_unico = (
        df_cad.withColumn("rn", F.row_number().over(janela))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )
    df_left_seguro = df_inf.join(
        df_cad_unico, df_inf["CNPJ_FUNDO_CLASSE"] == df_cad_unico["CNPJ_FUNDO"], how="left"
    )
    qtd_left_seguro = df_left_seguro.count()
    soma_segura = df_left_seguro.agg(F.sum("VL_PATRIM_LIQ")).collect()[0][0]

    return {
        "qtd_inf": qtd_inf,
        "qtd_cad": qtd_cad,
        "cnpjs_distintos_cad": cnpjs_distintos_cad,
        "qtd_left_bruto": qtd_left_bruto,
        "qtd_inner_bruto": qtd_inner_bruto,
        "qtd_sem_match": qtd_sem_match,
        "qtd_left_seguro": qtd_left_seguro,
        "soma_original": round(float(soma_original), 2),
        "soma_explodida": round(float(soma_explodida), 2),
        "soma_segura": round(float(soma_segura), 2),
    }


if __name__ == "__main__":
    spark = criar_sessao("cap07_ex01_cvm_join", master="local[*]")
    try:
        res = auditar_join_cvm(spark)
        if res is None:
            print("Arquivos CVM não encontrados. Rode: uv run python dados/baixar_dados.py")
        else:
            print(f"inf_diario_fi_202611: {res['qtd_inf']:,} linhas".replace(",", "."))
            print(f"cad_fi bruto:         {res['qtd_cad']:,} linhas ({res['cnpjs_distintos_cad']:,} CNPJs distintos)".replace(",", "."))
            print(f"LEFT JOIN sem deduplicar -> {res['qtd_left_bruto']:,} linhas (explosão!)".replace(",", "."))
            print(f"INNER JOIN bruto         -> {res['qtd_inner_bruto']:,} linhas".replace(",", "."))
            print(f"LEFT ANTI (sem match)    -> {res['qtd_sem_match']:,} linhas".replace(",", "."))
            print(f"LEFT JOIN após deduplicar cad_fi -> {res['qtd_left_seguro']:,} linhas (preservado!)".replace(",", "."))
            print(f"Soma VL_PATRIM_LIQ original:  {res['soma_original']:,.2f}")
            print(f"Soma VL_PATRIM_LIQ explodida: {res['soma_explodida']:,.2f} (+{res['soma_explodida'] - res['soma_original']:,.2f} indevidos!)")
            print(f"Soma VL_PATRIM_LIQ segura:    {res['soma_segura']:,.2f} (diferença={res['soma_segura'] - res['soma_original']:.2f})")
    finally:
        spark.stop()
