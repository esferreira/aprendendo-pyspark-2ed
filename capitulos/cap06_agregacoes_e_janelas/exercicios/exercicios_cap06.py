"""Esqueletos dos exercicios do Capitulo 6."""

from pyspark.sql import DataFrame


def resumir_vendas_por_regiao(df_pedidos: DataFrame) -> DataFrame:
    """(Verde) Agrega qtd_pedidos e faturamento de pedidos entregues por regiao."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 6.")


def ultimo_pedido_com_variacao(df_historico: DataFrame) -> DataFrame:
    """(Amarelo) Mantem ultimo pedido por cliente com valor_anterior e diferenca_anterior."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 6.")


def calcular_media_movel_3(df_cotas: DataFrame) -> DataFrame:
    """(Vermelho) Calcula media_movel_3 (atual + 2 anteriores) por cnpj."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 6.")
