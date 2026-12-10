"""Esqueletos dos exercicios do Capitulo 7."""

from pyspark.sql import DataFrame


def listar_vendas_sem_cadastro(df_vendas: DataFrame, df_clientes: DataFrame) -> DataFrame:
    """(Verde) Devolve vendas sem correspondencia em df_clientes via left_anti."""
    raise NotImplementedError("Implemente o exercicio verde do Cap. 7.")


def enriquecer_vendas_seguro(df_vendas: DataFrame, df_clientes_hist: DataFrame) -> DataFrame:
    """(Amarelo) Deduplica dimensao por data_atualizacao mais recente antes do left join."""
    raise NotImplementedError("Implemente o exercicio amarelo do Cap. 7.")


def juntar_clientes_ativos_preservando_vendas(
    df_vendas: DataFrame, df_clientes: DataFrame
) -> dict[str, object]:
    """(Vermelho) Filtra clientes ativos antes do left join preservando todas as vendas."""
    raise NotImplementedError("Implemente o exercicio vermelho do Cap. 7.")
