"""Exemplo 5 do Cap. 12: Quebre de proposito (VACUUM quebrando time travel) + Desconfie da IA."""

from __future__ import annotations

from pathlib import Path
import re
import shutil
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from capitulos.cap12_delta_lake.exemplos._delta_sessao import (
    carregar_cvm_delta,
    criar_sessao_delta,
    extrair_recorte_datas,
)

PASTA_BASE_PADRAO = Path("saidas/cap12/ex05_quebre_e_ia")


def _primeira_linha_erro(exc: Exception) -> str:
    linhas = [linha.strip().lstrip(":").strip() for linha in str(exc).splitlines() if linha.strip()]
    for linha in linhas:
        if re.search(r"\[[A-Z0-9_.]+\]|Operation not allowed", linha):
            return linha
    for linha in linhas:
        if not linha.startswith("An error occurred while calling"):
            return linha
    return linhas[0] if linhas else repr(exc)


def executar_quebras_e_armadilhas_ia(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_base: Path | str = PASTA_BASE_PADRAO,
) -> dict[str, object]:
    """Reproduz perda de time travel apos VACUUM 0h e dois erros comuns gerados por IA."""
    raiz = Path(pasta_base)
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True, exist_ok=True)

    df_cvm = carregar_cvm_delta(spark, caminho_csv)
    df_recorte, datas = extrair_recorte_datas(df_cvm, limite_cnpjs=50)
    df_lote = df_recorte.filter(F.col("DT_COMPTC") == F.lit(datas[0]).cast("date")).cache()
    esperado_n = df_lote.count()
    esperado_soma = round(
        float(df_lote.agg(F.sum("VL_PATRIM_LIQ")).collect()[0][0] or 0.0), 2
    )

    # 1. QUEBRE DE PROPOSITO: VACUUM RETAIN 0 HOURS destruindo versionAsOf=0
    pasta_quebra = raiz / "vacuum_quebra_time_travel"
    df_lote.write.format("delta").mode("overwrite").save(str(pasta_quebra))
    # Atualiza criando versao 1 e tornando os arquivos da v0 obsoletos
    df_lote.withColumn("VL_QUOTA", F.col("VL_QUOTA") * F.lit(1.01)).write.format(
        "delta"
    ).mode("overwrite").save(str(pasta_quebra))

    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    try:
        DeltaTable.forPath(spark, str(pasta_quebra)).vacuum(0)
    finally:
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")

    count_v0_metadados = int(
        spark.read.format("delta").option("versionAsOf", 0).load(str(pasta_quebra)).count()
    )

    erro_time_travel = ""
    try:
        (
            spark.read.format("delta")
            .option("versionAsOf", 0)
            .load(str(pasta_quebra))
            .select("CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ")
            .collect()
        )
    except Exception as exc:
        erro_time_travel = _primeira_linha_erro(exc)

    # 2. DESCONFIE DA IA (#1): reprocessamento com append em vez de MERGE duplica valores
    pasta_ia_append = raiz / "ia_append_duplicado"
    pasta_auditada_merge = raiz / "auditado_merge_idempotente"

    df_lote.write.format("delta").mode("overwrite").save(str(pasta_ia_append))
    df_lote.write.format("delta").mode("append").save(str(pasta_ia_append))
    r_ia = (
        spark.read.format("delta")
        .load(str(pasta_ia_append))
        .agg(F.count("*").alias("n"), F.round(F.sum("VL_PATRIM_LIQ"), 2).alias("soma"))
        .collect()[0]
    )

    df_lote.write.format("delta").mode("overwrite").save(str(pasta_auditada_merge))
    (
        DeltaTable.forPath(spark, str(pasta_auditada_merge))
        .alias("d")
        .merge(df_lote.alias("o"), "d.CNPJ_FUNDO_CLASSE = o.CNPJ_FUNDO_CLASSE AND d.DT_COMPTC = o.DT_COMPTC")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    r_aud = (
        spark.read.format("delta")
        .load(str(pasta_auditada_merge))
        .agg(F.count("*").alias("n"), F.round(F.sum("VL_PATRIM_LIQ"), 2).alias("soma"))
        .collect()[0]
    )

    # 3. DESCONFIE DA IA (#2): combinar PARTITIONED BY + CLUSTER BY no mesmo CREATE TABLE
    pasta_ilegal = raiz / "ia_partition_e_cluster"
    erro_partition_cluster = ""
    try:
        spark.sql(
            f"CREATE TABLE delta.`{pasta_ilegal.resolve().as_posix()}` "
            "(id INT, dt DATE) USING DELTA PARTITIONED BY (dt) CLUSTER BY (id)"
        )
    except Exception as exc:
        erro_partition_cluster = _primeira_linha_erro(exc)

    df_lote.unpersist()
    return {
        "esperado_n": esperado_n,
        "esperado_soma": esperado_soma,
        "count_v0_pos_vacuum_metadados": count_v0_metadados,
        "erro_time_travel_pos_vacuum": erro_time_travel,
        "ia_append_n": int(r_ia["n"]),
        "ia_append_soma": float(r_ia["soma"] or 0.0),
        "auditado_merge_n": int(r_aud["n"]),
        "auditado_merge_soma": float(r_aud["soma"] or 0.0),
        "erro_partition_cluster": erro_partition_cluster,
    }


def main() -> None:
    spark = criar_sessao_delta("cap12_ex05_quebre_ia", master="local[2]", memoria_driver="512m")
    try:
        res = executar_quebras_e_armadilhas_ia(spark)
        print("1) Quebre de proposito (ler versionAsOf=0 apos VACUUM 0h):")
        print(f"   count() sem ler colunas (via metadados do _delta_log): {res['count_v0_pos_vacuum_metadados']}")
        print(f"   select(...).collect() (tenta abrir Parquet apagado)  : {res['erro_time_travel_pos_vacuum']}")
        print("2) Desconfie da IA (#1) - reprocessar lote com append vs. MERGE idempotente:")
        print(f"   Esperado : n={res['esperado_n']} | soma={res['esperado_soma']:.2f}")
        print(f"   IA append: n={res['ia_append_n']} | soma={res['ia_append_soma']:.2f} (DUPLICADO!)")
        print(f"   Auditado : n={res['auditado_merge_n']} | soma={res['auditado_merge_soma']:.2f} (EXATO!)")
        print("3) Desconfie da IA (#2) - PARTITIONED BY + CLUSTER BY juntos:")
        print(f"   {res['erro_partition_cluster']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
