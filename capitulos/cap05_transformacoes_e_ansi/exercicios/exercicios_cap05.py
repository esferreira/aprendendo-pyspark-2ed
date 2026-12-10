"""Esqueletos dos exercicios do Capitulo 5."""

from pyspark.sql import DataFrame


def calcular_desconto_e_classe(df_itens: DataFrame) -> DataFrame:
    """(Verde) Calcula total_bruto e categoria_valor em uma chamada limpa."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 5.")


def ticket_medio_seguro(df_vendas: DataFrame) -> DataFrame:
    """(Amarelo) Calcula ticket_medio com try_divide e flag sem_vendas sob ANSI."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 5.")


def converter_e_auditar_inteiros(df_entrada: DataFrame) -> dict[str, int]:
    """(Vermelho) Converte codigo_num para INT com try_cast e contabiliza descartes."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 5.")
