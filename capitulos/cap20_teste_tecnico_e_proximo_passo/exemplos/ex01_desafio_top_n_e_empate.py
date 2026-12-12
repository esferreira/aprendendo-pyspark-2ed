"""Exemplo 1 do Cap. 20: Metodo dos 5 passos em Top-N com empate (row_number vs rank vs dense_rank)."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession, Window, functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap20_teste_tecnico_e_proximo_passo.exemplos._desafios_entrevista import (
    gerar_vendas_ranking,
)


def demonstrar_top_n_com_empate(spark: SparkSession) -> dict[str, object]:
    """Compara row_number, rank e dense_rank sobre Top-2 com empate exato no 2o lugar."""
    df = gerar_vendas_ranking(spark)
    df_valido = (
        df.withColumn("receita", F.expr("try_cast(receita_str AS DECIMAL(10, 2))"))
        .filter(F.col("receita").isNotNull() & (F.col("receita") > F.lit(0)))
        .drop("receita_str")
    )

    w_rn = Window.partitionBy("categoria").orderBy(F.col("receita").desc_nulls_last(), F.col("produto").asc())
    w_rank = Window.partitionBy("categoria").orderBy(F.col("receita").desc_nulls_last())
    ranqueado = (
        df_valido.withColumn("rn", F.row_number().over(w_rn))
        .withColumn("rk", F.rank().over(w_rank))
        .withColumn("drk", F.dense_rank().over(w_rank))
        .withColumn("drk_com_produto", F.dense_rank().over(w_rn))
    ).cache()

    try:
        top2_rn = [
            f"{r['categoria']}:{r['produto']}"
            for r in ranqueado.filter(F.col("rn") <= 2).orderBy("categoria", "rn").collect()
        ]
        top2_dense = [
            f"{r['categoria']}:{r['produto']}"
            for r in ranqueado.filter(F.col("drk") <= 2).orderBy("categoria", "drk", "produto").collect()
        ]
        eletronicos_ranks = [
            {
                "produto": str(r["produto"]),
                "receita": str(r["receita"]),
                "rn": int(r["rn"]),
                "rk": int(r["rk"]),
                "drk": int(r["drk"]),
                "drk_com_produto": int(r["drk_com_produto"]),
            }
            for r in ranqueado.filter(F.col("categoria") == "Eletronicos").orderBy("rn").collect()
        ]
        drk_com_produto_empate = [
            {"produto": x["produto"], "drk_com_produto": x["drk_com_produto"]}
            for x in eletronicos_ranks
            if x["receita"] == "1200.00"
        ]
    finally:
        ranqueado.unpersist()

    return {
        "linhas_entrada": int(df.count()),
        "linhas_validas": int(df_valido.count()),
        "eletronicos_ranks": eletronicos_ranks,
        "drk_com_produto_empate": drk_com_produto_empate,
        "top2_row_number": top2_rn,
        "top2_dense_rank": top2_dense,
    }


def main() -> None:
    spark = criar_sessao("cap20_ex01_top_n", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_top_n_com_empate(spark)
        print(f"Passo 1-2 (limpeza de nulo/negativo): {res['linhas_entrada']} -> {res['linhas_validas']} linhas validas")
        print("Eletronicos ranqueados (Mouse Pro e Teclado Mec empatados em 1200.00):")
        for linha in res["eletronicos_ranks"]:
            print(f"  {linha}")
        print(f"Filtro row_number <= 2 ({len(res['top2_row_number'])} itens) : {res['top2_row_number']}")
        print(f"Filtro dense_rank <= 2 ({len(res['top2_dense_rank'])} itens) : {res['top2_dense_rank']}")
        print(f"dense_rank COM produto na janela  : {res['drk_com_produto_empate']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
