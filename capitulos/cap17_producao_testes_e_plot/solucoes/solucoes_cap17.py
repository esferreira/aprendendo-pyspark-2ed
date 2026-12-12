"""Solucoes oficiais (gabarito) dos exercicios do Capitulo 17."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Mapping

from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

from capitulos.cap17_producao_testes_e_plot.exemplos._pipeline_producao import (
    calcular_receita_por_categoria,
    carregar_config_ambiente,
    limpar_pedidos_validos,
    registrar_evento_json,
)


def filtrar_e_padronizar_pedidos(
    df: DataFrame,
    valor_minimo: float = 0.0,
) -> DataFrame:
    """(Verde) Mantem pedidos pagos acima do valor minimo e padroniza uf/categoria."""
    return (
        df.filter(
            (F.col("status") == F.lit("PAGO"))
            & (F.col("valor") >= F.lit(float(valor_minimo)))
        )
        .withColumn("uf", F.upper(F.trim(F.col("uf"))))
        .withColumn("categoria", F.trim(F.col("categoria")))
    )


def validar_contrato_e_resumir(
    df: DataFrame,
    df_esperado: DataFrame,
    taxa_imposto: float = 0.10,
) -> DataFrame:
    """(Amarelo) Resume receita por categoria e valida schema e dados contra o esperado."""
    df_resumo = df.transform(limpar_pedidos_validos).transform(
        calcular_receita_por_categoria,
        taxa_imposto=taxa_imposto,
    )
    assertSchemaEqual(df_resumo.schema, df_esperado.schema, ignoreNullable=True)
    assertDataFrameEqual(df_resumo, df_esperado, checkRowOrder=False, rtol=1e-5)
    return df_resumo


def executar_job_observavel_com_plot(
    df_bruto: DataFrame,
    pasta_saida: Path,
    env: Mapping[str, str] | None = None,
    logger: logging.Logger | None = None,
) -> dict[str, object]:
    """(Vermelho) Carrega config por env, executa pipeline puro, gera plot HTML e log JSON."""
    cfg = carregar_config_ambiente(env)
    df_resumo = df_bruto.transform(
        limpar_pedidos_validos,
        valor_minimo=cfg.valor_minimo,
    ).transform(
        calcular_receita_por_categoria,
        taxa_imposto=cfg.taxa_imposto,
    )

    fig = df_resumo.plot.bar(x="categoria", y="receita_liquida")
    pasta_saida.mkdir(parents=True, exist_ok=True)
    html_path = pasta_saida / "grafico_job.html"
    html_path.write_text(fig.to_html(include_plotlyjs="cdn"), encoding="utf-8")

    log_alvo = logger if logger is not None else logging.getLogger("cap17.exercicio")
    log_json = registrar_evento_json(
        log_alvo,
        "job_cap17_concluido",
        ambiente=cfg.ambiente,
        categorias=int(df_resumo.count()),
    )
    return {
        "ambiente": cfg.ambiente,
        "df_resumo": df_resumo,
        "html_path": html_path,
        "log_json": log_json,
    }
