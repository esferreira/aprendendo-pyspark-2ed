"""Esqueletos dos exercicios do Capitulo 3 para o leitor implementar."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def filtrar_pedidos_entregues_com_total(df_pedidos: DataFrame) -> DataFrame:
    """(Verde) Filtra pedidos entregues e calcula valor_total sem shuffle."""
    raise NotImplementedError("Implemente o exercicio verde.")


def resumo_faturamento_por_regiao(df_pedidos: DataFrame) -> DataFrame:
    """(Amarelo) Retorna DataFrame agregado com qtd_pedidos e faturamento_total por regiao."""
    raise NotImplementedError("Implemente o exercicio amarelo.")


def auditar_particoes_sul(df_pedidos: DataFrame) -> dict[str, object]:
    """(Vermelho) Filtra regiao Sul sem shuffle e retorna metricas calculadas no cluster."""
    raise NotImplementedError("Implemente o exercicio vermelho.")
