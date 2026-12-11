"""Exemplo 3 do Cap. 12: Schema enforcement/evolution, OPTIMIZE e VACUUM."""

from __future__ import annotations

from pathlib import Path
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

PASTA_BASE_PADRAO = Path("saidas/cap12/ex03_schema_optimize_vacuum")


def _primeira_linha_erro(exc: Exception) -> str:
    for linha in str(exc).splitlines():
        texto = linha.strip().lstrip(":").strip()
        if texto:
            return texto
    return repr(exc)


def _contar_parquets_fisicos(pasta: Path) -> int:
    return sum(
        1
        for p in pasta.rglob("*.parquet")
        if p.is_file() and "_delta_log" not in p.parts
    )


def demonstrar_schema_optimize_e_vacuum(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_base: Path | str = PASTA_BASE_PADRAO,
) -> dict[str, object]:
    """Valida schema enforcement, mergeSchema=true, OPTIMIZE (bin-packing) e VACUUM."""
    raiz = Path(pasta_base)
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True, exist_ok=True)

    df_cvm = carregar_cvm_delta(spark, caminho_csv)
    df_recorte, datas = extrair_recorte_datas(df_cvm, limite_cnpjs=300)
    df_base = df_recorte.filter(F.col("DT_COMPTC") == F.lit(datas[0]).cast("date")).cache()

    pasta_delta = raiz / "fundos_manutencao"

    # Cria 12 pequenos lotes intencionais para simular small files dentro do Delta
    lotes = df_base.randomSplit([1.0] * 12, seed=42)
    lotes[0].write.format("delta").mode("overwrite").save(str(pasta_delta))
    for lote in lotes[1:]:
        lote.write.format("delta").mode("append").save(str(pasta_delta))

    n_antes = spark.read.format("delta").load(str(pasta_delta)).count()

    # 1. Schema enforcement: tentar gravar coluna nova sem mergeSchema falha em voz alta
    df_extra = (
        lotes[0]
        .limit(5)
        .withColumn(
            "PORTE_CLASSE",
            F.when(F.col("VL_PATRIM_LIQ") >= 1e9, F.lit("GRANDE")).otherwise(F.lit("PADRAO")),
        )
    )
    erro_schema = ""
    try:
        df_extra.write.format("delta").mode("append").save(str(pasta_delta))
    except Exception as exc:
        erro_schema = _primeira_linha_erro(exc)

    # 2. Schema evolution controlada com mergeSchema=true
    df_extra.write.format("delta").mode("append").option("mergeSchema", "true").save(
        str(pasta_delta)
    )
    df_pos_merge = spark.read.format("delta").load(str(pasta_delta))
    colunas_pos_evolucao = df_pos_merge.columns
    n_com_extra = df_pos_merge.count()
    n_nulos_antigos = df_pos_merge.filter(F.col("PORTE_CLASSE").isNull()).count()

    # 3. OPTIMIZE (bin-packing): compacta arquivos pequenos mantendo 100% das linhas
    tabela = DeltaTable.forPath(spark, str(pasta_delta))
    ativos_antes = tabela.detail().select("numFiles").collect()[0]["numFiles"]
    fisicos_antes_optimize = _contar_parquets_fisicos(pasta_delta)

    opt_metrics = tabela.optimize().executeCompaction().select("metrics.*").collect()[0]
    ativos_depois = tabela.detail().select("numFiles").collect()[0]["numFiles"]
    fisicos_apos_optimize = _contar_parquets_fisicos(pasta_delta)
    n_pos_optimize = spark.read.format("delta").load(str(pasta_delta)).count()

    # 4. VACUUM: bloqueio padrao (<168h), DRY RUN e limpeza controlada em lab (RETAIN 0 HOURS)
    erro_vacuum_padrao = ""
    try:
        tabela.vacuum(0)
    except Exception as exc:
        erro_vacuum_padrao = _primeira_linha_erro(exc)

    dry_run_arqs = spark.sql(
        f"VACUUM delta.`{pasta_delta.resolve().as_posix()}` RETAIN 168 HOURS DRY RUN"
    ).count()

    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    try:
        tabela.vacuum(0)
    finally:
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")

    fisicos_apos_vacuum = _contar_parquets_fisicos(pasta_delta)
    n_pos_vacuum = spark.read.format("delta").load(str(pasta_delta)).count()

    df_base.unpersist()
    return {
        "n_antes": n_antes,
        "erro_schema": erro_schema,
        "colunas_pos_evolucao": colunas_pos_evolucao,
        "n_com_extra": n_com_extra,
        "n_nulos_antigos": n_nulos_antigos,
        "ativos_antes": int(ativos_antes),
        "ativos_depois": int(ativos_depois),
        "optimize_removidos": int(opt_metrics["numFilesRemoved"]),
        "optimize_adicionados": int(opt_metrics["numFilesAdded"]),
        "fisicos_antes_optimize": fisicos_antes_optimize,
        "fisicos_apos_optimize": fisicos_apos_optimize,
        "fisicos_apos_vacuum": fisicos_apos_vacuum,
        "n_pos_optimize": n_pos_optimize,
        "n_pos_vacuum": n_pos_vacuum,
        "erro_vacuum_padrao": erro_vacuum_padrao,
        "dry_run_168h": dry_run_arqs,
    }


def main() -> None:
    spark = criar_sessao_delta("cap12_ex03_schema_opt_vac", master="local[2]", memoria_driver="512m")
    try:
        res = demonstrar_schema_optimize_e_vacuum(spark)
        print(f"Erro schema enforcement (sem mergeSchema): {res['erro_schema']}")
        print(
            f"Apos mergeSchema=true: linhas={res['n_com_extra']} (era {res['n_antes']}+5) | "
            f"linhas antigas com NULL em PORTE_CLASSE={res['n_nulos_antigos']}"
        )
        print(
            f"OPTIMIZE: ativos_no_snapshot {res['ativos_antes']} -> {res['ativos_depois']} | "
            f"removidos={res['optimize_removidos']} adicionados={res['optimize_adicionados']} | "
            f"parquets_fisicos_em_disco={res['fisicos_apos_optimize']}"
        )
        print(f"Trava de seguranca do VACUUM(0): {res['erro_vacuum_padrao']}")
        print(f"DRY RUN (RETAIN 168 HOURS) elegiveis: {res['dry_run_168h']}")
        print(
            f"Apos VACUUM RETAIN 0 HOURS (lab): parquets_fisicos {res['fisicos_apos_optimize']} -> {res['fisicos_apos_vacuum']} | "
            f"linhas_atuais={res['n_pos_vacuum']}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
