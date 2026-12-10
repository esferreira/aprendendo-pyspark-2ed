"""Exemplo 01 do Capitulo 7: explosao em cad_fi legado e casamento RCVM 175 em registro_classe."""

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


def _normalizar_cnpj(col_expr):
    return F.lpad(F.regexp_replace(col_expr, "[^0-9]", ""), 14, "0")


def auditar_join_cvm(spark: SparkSession) -> dict[str, object] | None:
    arq_inf = PASTA_CVM / "inf_diario_fi_202611.csv"
    arq_cad = PASTA_CVM / "cad_fi.csv"
    arq_reg_classe = PASTA_CVM / "registro_classe.csv"
    if not arq_inf.exists() or not arq_cad.exists():
        return None

    df_inf = (
        spark.read.option("header", True)
        .option("sep", ";")
        .schema(ESQUEMA_INF)
        .csv(str(arq_inf))
        .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ")
        .withColumn("cnpj_limpo", _normalizar_cnpj(F.col("CNPJ_FUNDO_CLASSE")))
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

    # 1. Cruzamento ingenuo direto com cad_fi legado (explode porque cad_fi tem CNPJs repetidos)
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

    # 2. Deduplicacao segura do cad_fi legado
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

    # 3. Cadastro oficial da RCVM 175 (registro_classe.csv): chave normalizada e deduplicada
    reg_stats: dict[str, object] = {}
    if arq_reg_classe.exists():
        df_cls = (
            spark.read.option("header", True)
            .option("sep", ";")
            .option("encoding", "ISO-8859-1")
            .csv(str(arq_reg_classe))
            .select("CNPJ_Classe", "Denominacao_Social", "Tipo_Classe", "Data_Registro")
            .withColumn("cnpj_limpo", _normalizar_cnpj(F.col("CNPJ_Classe")))
        )
        qtd_cls_bruto = df_cls.count()
        qtd_cls_distintos = df_cls.select("cnpj_limpo").distinct().count()
        janela_cls = Window.partitionBy("cnpj_limpo").orderBy(F.desc_nulls_last("Data_Registro"))
        df_cls_unico = (
            df_cls.withColumn("rn", F.row_number().over(janela_cls))
            .filter(F.col("rn") == 1)
            .drop("rn")
        )
        df_left_cls = df_inf.join(df_cls_unico, on="cnpj_limpo", how="left")
        qtd_left_cls = df_left_cls.count()
        qtd_match_cls = df_left_cls.filter(F.col("Denominacao_Social").isNotNull()).count()
        soma_cls = df_left_cls.agg(F.sum("VL_PATRIM_LIQ")).collect()[0][0]
        reg_stats = {
            "qtd_cls_bruto": qtd_cls_bruto,
            "qtd_cls_distintos": qtd_cls_distintos,
            "qtd_left_cls": qtd_left_cls,
            "qtd_match_cls": qtd_match_cls,
            "pct_match_cls": round(100.0 * qtd_match_cls / qtd_inf, 2),
            "soma_cls": round(float(soma_cls), 2),
        }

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
        **reg_stats,
    }


if __name__ == "__main__":
    spark = criar_sessao("cap07_ex01_cvm_join", master="local[*]")
    try:
        res = auditar_join_cvm(spark)
        if res is None:
            print("Arquivos CVM não encontrados. Rode: uv run python dados/baixar_dados.py")
        else:
            print(f"inf_diario_fi_202611: {res['qtd_inf']:,} linhas".replace(",", "."))
            print(f"cad_fi legado bruto:  {res['qtd_cad']:,} linhas ({res['cnpjs_distintos_cad']:,} CNPJs distintos)".replace(",", "."))
            print(f"LEFT JOIN sem deduplicar (cad_fi) -> {res['qtd_left_bruto']:,} linhas (explosão!)".replace(",", "."))
            print(f"INNER JOIN (cad_fi)               -> {res['qtd_inner_bruto']:,} linhas".replace(",", "."))
            print(f"LEFT ANTI sem match (cad_fi)      -> {res['qtd_sem_match']:,} linhas".replace(",", "."))
            print(f"LEFT JOIN após deduplicar cad_fi  -> {res['qtd_left_seguro']:,} linhas (preservado!)".replace(",", "."))
            print(f"Soma de controle original:  {res['soma_original']:,.2f}")
            print(f"Soma de controle explodida: {res['soma_explodida']:,.2f} (+{res['soma_explodida'] - res['soma_original']:,.2f} indevidos!)")
            print(f"Soma de controle segura:    {res['soma_segura']:,.2f} (diferença={res['soma_segura'] - res['soma_original']:.2f})")
            if "qtd_cls_bruto" in res:
                print(
                    f"\nCadastro RCVM 175 (registro_classe.csv): "
                    f"{res['qtd_cls_bruto']:,} linhas ({res['qtd_cls_distintos']:,} CNPJs únicos)".replace(",", ".")
                )
                print(
                    f"LEFT JOIN deduplicado (CNPJ normalizado) -> "
                    f"{res['qtd_left_cls']:,} linhas | casadas={res['qtd_match_cls']:,} ({res['pct_match_cls']:.2f}%)".replace(",", ".")
                )
                print(
                    f"Soma de controle com registro_classe: {res['soma_cls']:,.2f} "
                    f"(diferença={res['soma_cls'] - res['soma_original']:.2f})"
                )
    finally:
        spark.stop()
