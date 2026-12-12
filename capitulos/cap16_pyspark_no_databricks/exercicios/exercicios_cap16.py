"""Esqueletos dos exercicios do Capitulo 16."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame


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
    raise NotImplementedError("Implemente o exercicio verde do Cap. 16.")


def transformacao_portatil_serverless(
    df: DataFrame,
    taxa_imposto: float = 0.1,
    uf_filtro: str | None = None,
) -> DataFrame:
    """(Amarelo) Transformacao pura DataFrame compativel com Spark Connect / Serverless."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 16.")


def auditar_e_parametrizar_job(
    df: DataFrame,
    overrides: dict[str, str] | None = None,
    dbutils_obj: object | None = None,
) -> dict[str, object]:
    """(Vermelho) Resolve parametros portateis e executa resumo pronto para Job."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 16.")
