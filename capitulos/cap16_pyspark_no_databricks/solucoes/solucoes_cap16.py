"""Solucoes oficiais (gabarito) dos exercicios do Capitulo 16."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame
import pyspark.sql.functions as F

from capitulos.cap16_pyspark_no_databricks.exemplos._comum_cap16 import (
    ConfigAmbiente,
    enriquecer_e_resumir_pedidos,
)
from capitulos.cap16_pyspark_no_databricks.exemplos.ex04_widgets_parametros_e_jobs import (
    obter_parametro,
)


def resolver_destino_ambiente(
    ambiente: str,
    catalogo: str,
    esquema: str,
    volume: str,
    tabela: str,
    subcaminho: str,
    pasta_local: Path,
) -> dict[str, str]:
    """(Verde) Resolve nome em 3 niveis (UC) e caminho de Volume ou pasta local."""
    cfg = ConfigAmbiente(
        ambiente=ambiente,
        catalogo=catalogo,
        esquema=esquema,
        volume=volume,
        pasta_local=pasta_local,
    )
    return {
        "tabela": cfg.nome_tabela(tabela),
        "caminho": cfg.caminho_arquivo(subcaminho),
    }


def transformacao_portatil_serverless(
    df: DataFrame,
    taxa_imposto: float = 0.1,
    uf_filtro: str | None = None,
) -> DataFrame:
    """(Amarelo) Transformacao pura DataFrame compativel com Spark Connect / Serverless."""
    base = df.filter(F.col("uf") == F.lit(uf_filtro)) if uf_filtro else df
    return enriquecer_e_resumir_pedidos(base, taxa_imposto=taxa_imposto)


def auditar_e_parametrizar_job(
    df: DataFrame,
    overrides: dict[str, str] | None = None,
    dbutils_obj: object | None = None,
) -> dict[str, object]:
    """(Vermelho) Resolve parametros portateis e executa resumo pronto para Job."""
    ambiente = obter_parametro("ambiente", "local", overrides=overrides, dbutils_obj=dbutils_obj)
    catalogo = obter_parametro("catalogo", "spark_catalog", overrides=overrides, dbutils_obj=dbutils_obj)
    esquema = obter_parametro("esquema", "vendas", overrides=overrides, dbutils_obj=dbutils_obj)
    volume = obter_parametro("volume", "arquivos_brutos", overrides=overrides, dbutils_obj=dbutils_obj)
    uf = obter_parametro("uf", "TODAS", overrides=overrides, dbutils_obj=dbutils_obj)

    cfg = ConfigAmbiente(ambiente=ambiente, catalogo=catalogo, esquema=esquema, volume=volume)
    df_resumo = transformacao_portatil_serverless(
        df,
        uf_filtro=None if uf == "TODAS" else uf,
    )
    resumo_linhas = [
        {
            "categoria": r["categoria"],
            "qtd_pedidos": int(r["qtd_pedidos"]),
            "receita_liquida": float(r["receita_liquida"]),
        }
        for r in df_resumo.collect()
    ]
    return {
        "tabela_destino": cfg.nome_tabela("resumo_job"),
        "caminho_entrada": cfg.caminho_arquivo("pedidos/entrada.json"),
        "resumo_linhas": resumo_linhas,
    }
