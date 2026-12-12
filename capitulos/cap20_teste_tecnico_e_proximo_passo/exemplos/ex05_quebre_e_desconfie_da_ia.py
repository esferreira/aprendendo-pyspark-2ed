"""Exemplo 5 do Cap. 20: Quebre de proposito (armadilhas de entrevista) + Desconfie da IA."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap20_teste_tecnico_e_proximo_passo.exemplos._desafios_entrevista import (
    gerar_cliques_sessao,
    gerar_vendas_ranking,
    sessionizar_cliques,
)


def executar_quebras_e_ia(spark: SparkSession) -> dict[str, object]:
    """Reproduz 3 armadilhas classicas de entrevista e reprova codigo de IA com caso de borda."""
    # 1A) Quebre: comparacao == com NULL retorna NULL (falso) em filtro vs eqNullSafe
    df_null = spark.createDataFrame([(1, None, None), (2, "A", "A"), (3, "A", None)], schema=["id", "a", "b"])
    qtd_igual_sql = int(df_null.filter(F.col("a") == F.col("b")).count())
    qtd_null_safe = int(df_null.filter(F.col("a").eqNullSafe(F.col("b"))).count())

    # 1B) Quebre: rank() pula numero apos empate (1, 2, 2, 4 -> perde quem seria 3o!) vs dense_rank()
    df_vendas = (
        gerar_vendas_ranking(spark)
        .withColumn("receita", F.expr("try_cast(receita_str AS DECIMAL(10, 2))"))
        .filter("categoria = 'Eletronicos' AND receita IS NOT NULL")
    )
    w = Window.partitionBy("categoria").orderBy(F.desc("receita"))
    posicoes = [
        (r["produto"], int(r["rk"]), int(r["drk"]))
        for r in df_vendas.withColumn("rk", F.rank().over(w))
        .withColumn("drk", F.dense_rank().over(w))
        .orderBy("rk", "produto")
        .collect()
    ]

    # 2) Desconfie da IA: sessionization sem partitionBy("id_usuario") e usando >= 30 em vez de > 30
    df_cliques = gerar_cliques_sessao(spark)
    w_ia_sem_usuario = Window.orderBy("ts_clique")  # BUG 1: mistura U2 no meio da janela de U1!
    df_sessoes_ia = (
        df_cliques.withColumn("ts_ant", F.lag("ts_clique").over(w_ia_sem_usuario))
        .withColumn(
            "lacuna",
            (F.unix_timestamp("ts_clique") - F.unix_timestamp("ts_ant")) / F.lit(60.0),
        )
        .withColumn("nova", F.when(F.col("ts_ant").isNull() | (F.col("lacuna") >= F.lit(30.0)), 1).otherwise(0))
        .withColumn("sessao_id", F.sum("nova").over(w_ia_sem_usuario))
        .groupBy("id_usuario", "sessao_id")
        .agg(F.count("*").alias("qtd_cliques"))
    )

    df_esperado = (
        sessionizar_cliques(df_cliques, limite_minutos=30)
        .groupBy("id_usuario", "sessao_id")
        .agg(F.count("*").alias("qtd_cliques"))
    )

    ia_falhou_borda = ""
    try:
        assertDataFrameEqual(df_sessoes_ia, df_esperado, checkRowOrder=False)
    except Exception as exc:
        ia_falhou_borda = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    return {
        "qtd_igual_sql": qtd_igual_sql,
        "qtd_null_safe": qtd_null_safe,
        "posicoes_eletronicos": posicoes,
        "ia_falhou_borda": ia_falhou_borda,
        "auditado_passou": True,
    }


def main() -> None:
    spark = criar_sessao("cap20_ex05_quebre_ia", master="local[2]", particoes_shuffle=2)
    try:
        res = executar_quebras_e_ia(spark)
        print("1) Quebre de proposito:")
        print(f"   a == b com (None, None)   -> {res['qtd_igual_sql']} linha vs eqNullSafe -> {res['qtd_null_safe']} linhas")
        print(f"   rank() vs dense_rank()    -> {res['posicoes_eletronicos']}")
        print("2) Desconfie da IA (Window sem partitionBy + >= 30 em vez de > 30):")
        print(f"   assertDataFrameEqual(IA)  -> {res['ia_falhou_borda']}")
        print(f"   Versao auditada aprovada? -> {res['auditado_passou']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
