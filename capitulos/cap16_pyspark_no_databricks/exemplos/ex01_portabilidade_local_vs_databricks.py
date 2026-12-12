"""Exemplo 1 do Cap. 16: Portabilidade local <-> Databricks e namespaces em 3 niveis."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap16_pyspark_no_databricks.exemplos._comum_cap16 import (
    ConfigAmbiente,
    enriquecer_e_resumir_pedidos,
    gerar_pedidos_cap16,
)


def demonstrar_portabilidade(spark: SparkSession) -> dict[str, object]:
    """Resolve destinos locais e Databricks sem acoplar a transformacao de negocio."""
    cfg_local = ConfigAmbiente(ambiente="local")
    cfg_databricks = ConfigAmbiente(
        ambiente="databricks",
        catalogo="empresa_prod",
        esquema="vendas_prata",
        volume="landing",
    )

    catalogo_atual = spark.catalog.currentCatalog()
    df_pedidos = gerar_pedidos_cap16(spark)
    linhas_resumo = [
        {
            "categoria": r["categoria"],
            "qtd_pedidos": int(r["qtd_pedidos"]),
            "receita_liquida": float(r["receita_liquida"]),
        }
        for r in enriquecer_e_resumir_pedidos(df_pedidos).collect()
    ]

    return {
        "catalogo_sessao_local": catalogo_atual,
        "tabela_local": cfg_local.nome_tabela("resumo_pedidos"),
        "tabela_databricks": cfg_databricks.nome_tabela("resumo_pedidos"),
        "caminho_local": cfg_local.caminho_arquivo("pedidos/lote_01.json"),
        "caminho_volume_databricks": cfg_databricks.caminho_arquivo("pedidos/lote_01.json"),
        "linhas_resumo": linhas_resumo,
    }


def main() -> None:
    spark = criar_sessao("cap16_ex01_portabilidade", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_portabilidade(spark)
        print(f"Catalogo ativo no Spark local       : {res['catalogo_sessao_local']}")
        print(f"Tabela em 3 niveis (local)          : {res['tabela_local']}")
        print(f"Tabela em 3 niveis (Databricks UC)  : {res['tabela_databricks']}")
        print(f"Caminho local                       : {res['caminho_local']}")
        print(f"Caminho Volume UC (Databricks)      : {res['caminho_volume_databricks']}")
        print("Resumo calculado (mesma logica nos dois ambientes):")
        for linha in res["linhas_resumo"]:
            print(f"  {linha}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
