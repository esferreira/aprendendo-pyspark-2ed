"""Exemplo 04 do Capitulo 7 (Quebre de proposito): filtro pos-left-join e AMBIGUOUS_REFERENCE."""

import logging

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao


def demonstrar_armadilhas_join(spark: SparkSession) -> dict[str, object]:
    df_esq = spark.createDataFrame(
        [("P1", "C1"), ("P2", "C9")],
        ["id_pedido", "id_cliente"],
    )
    df_dir = spark.createDataFrame(
        [("C1", "ATIVO"), ("C2", "ATIVO")],
        ["id_cliente", "status"],
    )

    # Armadilha 1: filtrar coluna da direita no WHERE depois de um LEFT JOIN descarta P2!
    df_left = df_esq.join(df_dir, on="id_cliente", how="left")
    qtd_left = df_left.count()
    qtd_apos_where = df_left.filter(F.col("status") == "ATIVO").count()

    # Correto: filtrar a tabela direita ANTES ou dentro da condicao do join
    df_dir_ativo = df_dir.filter(F.col("status") == "ATIVO")
    qtd_left_correto = df_esq.join(df_dir_ativo, on="id_cliente", how="left").count()

    # Armadilha 2: join por expressao mantem duas colunas 'id_cliente' e gera AMBIGUOUS_REFERENCE
    logger_qc = logging.getLogger("DataFrameQueryContextLogger")
    anterior = logger_qc.disabled
    logger_qc.disabled = True
    erro_ambiguidade = ""
    try:
        df_dup_col = df_esq.join(
            df_dir, df_esq["id_cliente"] == df_dir["id_cliente"], how="inner"
        )
        try:
            df_dup_col.select("id_cliente").collect()
        except AnalysisException as exc:
            erro_ambiguidade = exc.getCondition() or type(exc).__name__
    finally:
        logger_qc.disabled = anterior

    return {
        "qtd_left": qtd_left,
        "qtd_apos_where": qtd_apos_where,
        "qtd_left_correto": qtd_left_correto,
        "erro_ambiguidade": erro_ambiguidade,
    }


if __name__ == "__main__":
    spark = criar_sessao("cap07_ex04_armadilhas")
    try:
        res = demonstrar_armadilhas_join(spark)
        print(f"LEFT JOIN puro:                {res['qtd_left']} linhas")
        print(f"LEFT JOIN + filter(dir==ATIVO): {res['qtd_apos_where']} linha (virou INNER silencioso!)")
        print(f"Filtrando direita antes do join: {res['qtd_left_correto']} linhas (LEFT preservado)")
        print(f"Erro por coluna repetida:      {res['erro_ambiguidade']}")
    finally:
        spark.stop()
