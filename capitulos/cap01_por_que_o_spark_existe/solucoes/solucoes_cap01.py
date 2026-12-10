"""Solucoes comentadas dos exercicios do Capitulo 1."""

from pyspark.sql import DataFrame, functions as F


def recomendar_ferramenta(
    tamanho_gb: float,
    precisa_cluster: bool,
    ecossistema_lakehouse: bool,
) -> str:
    """(Verde) Decide ferramenta pelo volume, necessidade distribuida e lakehouse."""
    if precisa_cluster or ecossistema_lakehouse or tamanho_gb >= 10.0:
        return "pyspark"
    if tamanho_gb < 1.0:
        return "pandas"
    return "duckdb_ou_polars"


def resumir_entregues_pyspark(df_pedidos: DataFrame) -> DataFrame:
    """(Amarelo) Agregacao por regiao mantendo retorno preguicoso em DataFrame."""
    return (
        df_pedidos.filter(F.col("status") == "entregue")
        .groupBy("regiao")
        .agg(F.count("*").alias("qtd_entregues"))
        .orderBy("regiao")
    )


def diagnosticar_antipadrao_sessao(
    num_arquivos: int, tempo_subida_s: float
) -> dict[str, object]:
    """(Vermelho) Calcula sobrecarga de inicializar N sessoes Spark no lugar de 1."""
    sessoes_extras = max(0, num_arquivos - 1)
    return {
        "desperdicio_s": round(sessoes_extras * tempo_subida_s, 2),
        "recomendacao": "sessao_unica_ou_motor_local",
    }
