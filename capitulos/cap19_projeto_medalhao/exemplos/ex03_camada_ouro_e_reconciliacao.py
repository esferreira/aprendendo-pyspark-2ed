"""Exemplo 3 do Cap. 19: Camada Ouro, reconciliacao contabil, assertDataFrameEqual e log JSON."""

from __future__ import annotations

import io
import logging
from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession, functions as F
from pyspark.testing import assertSchemaEqual

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap19_projeto_medalhao.exemplos._medalhao_core import (
    ConfigMedalhao,
    SCHEMA_OURO,
    agregar_ouro_faturamento,
    deduplicar_pedidos_recentes,
    gerar_dimensao_clientes,
    gerar_lote_bruto_sujo,
    ingerir_bronze,
    reconciliar_e_registrar_lote,
    refinar_prata_e_quarentena,
)


def executar_ouro_e_reconciliacao(spark: SparkSession, n_base: int = 40_000) -> dict[str, object]:
    """Executa esteira ponta a ponta Bronze -> Prata -> Ouro com reconciliacao e log estruturado."""
    cfg = ConfigMedalhao(ambiente="prod", lote_id="2026-06", max_taxa_rejeicao=0.10)
    buf = io.StringIO()
    logger = logging.getLogger("cap19.medalhao.prod")
    logger.handlers.clear()
    h = logging.StreamHandler(buf)
    h.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
    logger.addHandler(h)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    df_clientes = gerar_dimensao_clientes(spark)
    df_bronze = ingerir_bronze(
        gerar_lote_bruto_sujo(spark, n_base=n_base, lote_id=cfg.lote_id, particoes=cfg.particoes_shuffle),
        lote_id=cfg.lote_id,
        origem=cfg.origem,
    ).cache()

    try:
        n_bronze = int(df_bronze.count())
        df_dedup = deduplicar_pedidos_recentes(df_bronze).cache()
        try:
            n_dedup = int(df_dedup.count())
            df_prata, df_quarentena = refinar_prata_e_quarentena(df_dedup, df_clientes)
            n_prata = int(df_prata.count())
            n_quarentena = int(df_quarentena.count())

            df_ouro = agregar_ouro_faturamento(df_prata).cache()
            try:
                assertSchemaEqual(df_ouro.schema, SCHEMA_OURO, ignoreNullable=True)
                resumo = reconciliar_e_registrar_lote(n_bronze, n_dedup, n_prata, n_quarentena, cfg, logger)

                receita_total = float(df_ouro.agg(F.round(F.sum("receita_bruta"), 2)).first()[0])
                amostra_ouro = [
                    {
                        "ano_mes": str(r["ano_mes"]),
                        "regiao": str(r["regiao"]),
                        "categoria": str(r["categoria"]),
                        "qtd_pedidos": int(r["qtd_pedidos"]),
                        "receita_bruta": float(r["receita_bruta"]),
                    }
                    for r in df_ouro.limit(3).collect()
                ]
            finally:
                df_ouro.unpersist()
        finally:
            df_dedup.unpersist()
    finally:
        df_bronze.unpersist()

    return {
        "reconciliacao": resumo,
        "linhas_ouro": int(len(amostra_ouro)),
        "receita_total_ouro": receita_total,
        "amostra_ouro": amostra_ouro,
        "log_emitido": buf.getvalue().strip(),
    }


def main() -> None:
    spark = criar_sessao("cap19_ex03_ouro", master="local[2]", particoes_shuffle=4)
    try:
        res = executar_ouro_e_reconciliacao(spark)
        rec = res["reconciliacao"]
        print(
            f"Reconciliacao: bronze={rec['n_bronze']} | dup={rec['n_duplicatas_removidas']} "
            f"+ prata={rec['n_prata']} + quarentena={rec['n_quarentena']} | fechamento_ok={rec['fechamento_ok']}"
        )
        print(f"Taxa de rejeicao : {rec['taxa_rejeicao']} (aprovada={rec['qualidade_aprovada']})")
        print(f"Receita total Ouro: {res['receita_total_ouro']:.2f}")
        print(f"Amostra Ouro     : {res['amostra_ouro']}")
        print(f"Log estruturado  : {res['log_emitido']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
