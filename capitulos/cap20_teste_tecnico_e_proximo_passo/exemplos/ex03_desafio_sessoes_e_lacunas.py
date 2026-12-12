"""Exemplo 3 do Cap. 20: Sessionization com Window + lag + bordas (30 min vs 31 min) + assertDataFrameEqual."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession, functions as F
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap20_teste_tecnico_e_proximo_passo.exemplos._desafios_entrevista import (
    gerar_cliques_sessao,
    sessionizar_cliques,
)


def demonstrar_sessionizacao(spark: SparkSession) -> dict[str, object]:
    """Resolve sessionization de 30 min e valida exatamente os casos de borda com assertDataFrameEqual."""
    df_cliques = gerar_cliques_sessao(spark)
    df_sessoes = (
        sessionizar_cliques(df_cliques, limite_minutos=30)
        .groupBy("id_usuario", "sessao_id")
        .agg(F.count("*").alias("qtd_cliques"))
        .orderBy("id_usuario", "sessao_id")
    )

    df_esperado = spark.createDataFrame(
        [
            ("U1", 1, 2),  # 10:00 + 10:30 (exatos 30 min -> mesma sessao)
            ("U1", 2, 1),  # 11:01 (31 min apos 10:30 -> nova sessao)
            ("U2", 1, 1),  # unico clique isolado -> sessao 1
        ],
        schema=["id_usuario", "sessao_id", "qtd_cliques"],
    )
    assertDataFrameEqual(df_sessoes, df_esperado, checkRowOrder=False)

    linhas = [
        {"id_usuario": str(r["id_usuario"]), "sessao_id": int(r["sessao_id"]), "qtd_cliques": int(r["qtd_cliques"])}
        for r in df_sessoes.collect()
    ]
    return {"bordas_aprovadas": True, "sessoes": linhas}


def main() -> None:
    spark = criar_sessao("cap20_ex03_sessoes", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_sessionizacao(spark)
        print(f"assertDataFrameEqual (bordas 30 vs 31 min): {res['bordas_aprovadas']}")
        print(f"Sessoes calculadas                        : {res['sessoes']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
