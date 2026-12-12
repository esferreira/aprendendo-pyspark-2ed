"""Exemplo 2 do Cap. 20: Evitar explosao de join, tratar NULL com eqNullSafe e inspecionar BroadcastHashJoin."""

from __future__ import annotations

from contextlib import redirect_stdout
import io
from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap20_teste_tecnico_e_proximo_passo.exemplos._desafios_entrevista import (
    gerar_pedidos_e_promocoes,
)


def demonstrar_join_e_nulos(spark: SparkSession) -> dict[str, object]:
    """Mostra explosao em join 1:N nao deduplicado, pre-agregacao segura e eqNullSafe."""
    df_pedidos, df_promos = gerar_pedidos_e_promocoes(spark)

    # Caminho errado: join direto com df_promos contendo 2 linhas para SKU-A
    df_explodido = df_pedidos.join(df_promos, on="id_produto", how="left")
    qtd_explodida = int(df_explodido.count())
    receita_explodida = float(df_explodido.agg(F.sum(F.col("qtd") * F.col("preco"))).first()[0])

    # Caminho auditado: pre-agrega dimensao removendo chave nula antes do left broadcast join
    df_promos_unica = (
        df_promos.filter(F.col("id_produto").isNotNull())
        .groupBy("id_produto")
        .agg(F.max("desconto").alias("maior_desconto"))
    )
    df_seguro = df_pedidos.join(F.broadcast(df_promos_unica), on="id_produto", how="left")
    qtd_segura = int(df_seguro.count())
    receita_real = float(df_seguro.agg(F.sum(F.col("qtd") * F.col("preco"))).first()[0])

    buf = io.StringIO()
    with redirect_stdout(buf):
        df_seguro.explain("formatted")
    plano = buf.getvalue()

    # Comparacao == vs eqNullSafe em chaves nulas (P3 x PROMO_ORFA)
    match_igual_sql = int(df_pedidos.join(df_promos, df_pedidos.id_produto == df_promos.id_produto, "inner").count())
    match_null_safe = int(
        df_pedidos.join(df_promos, df_pedidos.id_produto.eqNullSafe(df_promos.id_produto), "inner").count()
    )

    return {
        "qtd_pedidos": int(df_pedidos.count()),
        "qtd_explodida": qtd_explodida,
        "receita_explodida": receita_explodida,
        "qtd_segura": qtd_segura,
        "receita_real": receita_real,
        "tem_broadcast_hash_join": "BroadcastHashJoin" in plano,
        "trecho_plano": "\n".join(plano.splitlines()[:10]),
        "match_igual_sql": match_igual_sql,
        "match_eq_null_safe": match_null_safe,
    }


def main() -> None:
    spark = criar_sessao("cap20_ex02_join_nulos", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_join_e_nulos(spark)
        print(f"Pedidos originais           : {res['qtd_pedidos']} (receita real={res['receita_real']:.2f})")
        print(f"Join direto (explosao SKU-A): {res['qtd_explodida']} linhas (receita inflada={res['receita_explodida']:.2f})")
        print(f"Join seguro (pre-agregado)  : {res['qtd_segura']} linhas (receita exata={res['receita_real']:.2f})")
        print(f"BroadcastHashJoin no plano? : {res['tem_broadcast_hash_join']}")
        print(res["trecho_plano"])
        print(f"Inner join == vs eqNullSafe : == deu {res['match_igual_sql']} | eqNullSafe deu {res['match_eq_null_safe']} (casou P3=None!)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
