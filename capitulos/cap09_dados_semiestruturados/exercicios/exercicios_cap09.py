"""Esqueletos dos exercicios do Capitulo 9."""

from pyspark.sql import DataFrame


def achatar_municipios_ibge(df_municipios: DataFrame) -> DataFrame:
    """(Verde) Achata campos STRUCT aninhados do IBGE, incluindo chaves com hifen."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 9.")


def calcular_totais_com_hof(df_pedidos: DataFrame) -> DataFrame:
    """(Amarelo) Calcula total_bruto e qtd_itens_caros com filter e aggregate (sem explode)."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 9.")


def auditar_webhooks_variant(df_eventos: DataFrame) -> DataFrame:
    """(Vermelho) Usa try_parse_json e try_variant_get sobre payloads heterogeneos e corrompidos."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 9.")
