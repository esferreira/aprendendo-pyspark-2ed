"""Exemplo 1 do Cap. 19: Ingestao Bronze com linhagem preservada e sem perda de dados brutos."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap19_projeto_medalhao.exemplos._medalhao_core import (
    ConfigMedalhao,
    gerar_lote_bruto_sujo,
    ingerir_bronze,
)


def executar_ingestao_bronze(
    spark: SparkSession,
    cfg: ConfigMedalhao | None = None,
    n_base: int = 40_000,
) -> dict[str, object]:
    """Gera lote sujo deterministico e aplica metadados imutaveis da camada Bronze."""
    conf = cfg or ConfigMedalhao()
    df_raw = gerar_lote_bruto_sujo(spark, n_base=n_base, lote_id=conf.lote_id, particoes=conf.particoes_shuffle)
    df_bronze = ingerir_bronze(df_raw, lote_id=conf.lote_id, origem=conf.origem)

    n_bronze = int(df_bronze.count())
    n_pedidos_distintos = int(df_bronze.select("id_pedido").distinct().count())
    amostra = [
        {
            "id_pedido": str(r["id_pedido"]),
            "categoria_raw": str(r["categoria_raw"]),
            "valor_unit_str": str(r["valor_unit_str"]),
            "ts_atualizacao": str(r["ts_atualizacao"]),
            "_lote_id": str(r["_lote_id"]),
        }
        for r in df_bronze.orderBy("id_pedido", "ts_atualizacao").limit(3).collect()
    ]
    return {
        "lote_id": conf.lote_id,
        "colunas_bronze": list(df_bronze.columns),
        "n_bronze": n_bronze,
        "n_pedidos_distintos": n_pedidos_distintos,
        "duplicatas_esperadas": n_bronze - n_pedidos_distintos,
        "amostra": amostra,
    }


def main() -> None:
    spark = criar_sessao("cap19_ex01_bronze", master="local[2]", particoes_shuffle=4)
    try:
        res = executar_ingestao_bronze(spark)
        print(f"Lote ingerido na Bronze : {res['lote_id']}")
        print(f"Colunas na Bronze       : {res['colunas_bronze']}")
        print(
            f"Registros totais        : {res['n_bronze']} "
            f"(pedidos distintos={res['n_pedidos_distintos']}, duplicatas={res['duplicatas_esperadas']})"
        )
        print(f"Amostra bruta intacta   : {res['amostra']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
