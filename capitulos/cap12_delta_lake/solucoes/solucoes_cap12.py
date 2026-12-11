"""Solucoes oficiais (gabarito) dos exercicios do Capitulo 12."""

from __future__ import annotations

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def gravar_e_auditar_versoes_delta(
    spark: SparkSession,
    df_v0: DataFrame,
    df_v1: DataFrame,
    pasta_tabela: Path | str,
) -> dict[str, int]:
    """(Verde) Grava v0 (overwrite) e v1 (append), rele via versionAsOf e conta versoes."""
    destino = str(pasta_tabela)
    df_v0.write.format("delta").mode("overwrite").save(destino)
    df_v1.write.format("delta").mode("append").save(destino)

    linhas_v0 = spark.read.format("delta").option("versionAsOf", 0).load(destino).count()
    linhas_v1 = spark.read.format("delta").option("versionAsOf", 1).load(destino).count()
    total_versoes = DeltaTable.forPath(spark, destino).history().count()

    return {
        "linhas_v0": int(linhas_v0),
        "linhas_v1": int(linhas_v1),
        "total_versoes": int(total_versoes),
    }


def executar_merge_idempotente(
    spark: SparkSession,
    pasta_tabela: Path | str,
    df_lote: DataFrame,
    coluna_chave: str,
) -> dict[str, int]:
    """(Amarelo) Executa MERGE upsert por coluna_chave retornando linhas e versao atual."""
    destino = str(pasta_tabela)
    tabela = DeltaTable.forPath(spark, destino)
    (
        tabela.alias("destino")
        .merge(
            df_lote.alias("origem"),
            f"destino.{coluna_chave} = origem.{coluna_chave}",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    linhas_atuais = spark.read.format("delta").load(destino).count()
    versao_recente = tabela.history(1).select("version").collect()[0]["version"]
    return {
        "linhas_atuais": int(linhas_atuais),
        "versao_mais_recente": int(versao_recente),
    }


def evoluir_schema_e_compactar(
    spark: SparkSession,
    pasta_tabela: Path | str,
    df_extra: DataFrame,
) -> dict[str, object]:
    """(Vermelho) Grava df_extra com mergeSchema=true, executa OPTIMIZE e retorna metricas."""
    destino = str(pasta_tabela)
    (
        df_extra.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(destino)
    )

    tabela = DeltaTable.forPath(spark, destino)
    opt_metrics = tabela.optimize().executeCompaction().select("metrics.*").collect()[0]
    ativos = tabela.detail().select("numFiles").collect()[0]["numFiles"]
    df_atual = spark.read.format("delta").load(destino)

    return {
        "colunas": list(df_atual.columns),
        "linhas_totais": int(df_atual.count()),
        "arquivos_ativos": int(ativos),
        "removidos_no_optimize": int(opt_metrics["numFilesRemoved"]),
    }
