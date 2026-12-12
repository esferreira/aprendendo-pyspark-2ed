"""Exemplo 2 do Cap. 19: Refino Prata + Quarentena + validacao de schema com assertSchemaEqual."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession, functions as F
from pyspark.testing import assertSchemaEqual

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap19_projeto_medalhao.exemplos._medalhao_core import (
    SCHEMA_PRATA,
    deduplicar_pedidos_recentes,
    gerar_dimensao_clientes,
    gerar_lote_bruto_sujo,
    ingerir_bronze,
    refinar_prata_e_quarentena,
)


def executar_prata_e_quarentena(spark: SparkSession, n_base: int = 40_000) -> dict[str, object]:
    """Deduplica Bronze e separa registros aprovados (Prata) de rejeicoes rastreaveis (Quarentena)."""
    df_clientes = gerar_dimensao_clientes(spark)
    df_raw = gerar_lote_bruto_sujo(spark, n_base=n_base, lote_id="2026-06", particoes=4)
    df_bronze = ingerir_bronze(df_raw, lote_id="2026-06")

    df_dedup = deduplicar_pedidos_recentes(df_bronze).cache()
    try:
        n_bronze = int(df_bronze.count())
        n_dedup = int(df_dedup.count())
        df_prata, df_quarentena = refinar_prata_e_quarentena(df_dedup, df_clientes)

        assertSchemaEqual(df_prata.schema, SCHEMA_PRATA, ignoreNullable=True)

        n_prata = int(df_prata.count())
        n_quarentena = int(df_quarentena.count())
        motivos = {
            str(r["motivo_rejeicao"]): int(r["qtd"])
            for r in df_quarentena.groupBy("motivo_rejeicao")
            .agg(F.count("*").alias("qtd"))
            .orderBy("motivo_rejeicao")
            .collect()
        }
    finally:
        df_dedup.unpersist()

    return {
        "n_bronze": n_bronze,
        "n_dedup": n_dedup,
        "n_duplicatas_removidas": n_bronze - n_dedup,
        "n_prata": n_prata,
        "n_quarentena": n_quarentena,
        "motivos_quarentena": motivos,
        "schema_prata_valido": True,
    }


def main() -> None:
    spark = criar_sessao("cap19_ex02_prata", master="local[2]", particoes_shuffle=4)
    try:
        res = executar_prata_e_quarentena(spark)
        print(f"Bronze -> Dedup : {res['n_bronze']} -> {res['n_dedup']} (duplicatas removidas={res['n_duplicatas_removidas']})")
        print(f"Prata valida    : {res['n_prata']} | Schema aprovado? {res['schema_prata_valido']}")
        print(f"Quarentena      : {res['n_quarentena']} registros -> {res['motivos_quarentena']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
