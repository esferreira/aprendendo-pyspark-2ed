"""Exemplo 1 do Cap. 12: Parquet puro vs. Delta Lake (ACID, _delta_log e DESCRIBE HISTORY)."""

from __future__ import annotations

import json
from pathlib import Path
import re
import shutil
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from capitulos.cap12_delta_lake.exemplos._delta_sessao import (
    carregar_cvm_delta,
    criar_sessao_delta,
    extrair_recorte_datas,
)

PASTA_BASE_PADRAO = Path("saidas/cap12/ex01_acid_e_log")


def _extrair_condicao_erro(exc: Exception) -> str:
    linhas = [linha.strip().lstrip(":").strip() for linha in str(exc).splitlines() if linha.strip()]
    for linha in linhas:
        if re.search(r"\[[A-Z0-9_.]+\]|Operation not allowed", linha):
            return linha
    for linha in linhas:
        if not linha.startswith("An error occurred while calling"):
            return linha
    return linhas[0] if linhas else repr(exc)


def _provocar_falha_overwrite(df_base: DataFrame) -> DataFrame:
    """Constroi DataFrame cujo ultimo registro dispara erro em execucao real de tarefa."""
    alvo = df_base.select("CNPJ_FUNDO_CLASSE").orderBy("CNPJ_FUNDO_CLASSE").limit(1).collect()[0][0]
    return df_base.withColumn(
        "VL_PATRIM_LIQ",
        F.when(
            F.col("CNPJ_FUNDO_CLASSE") == F.lit(alvo),
            F.raise_error("Falha simulada no meio do overwrite"),
        ).otherwise(F.col("VL_PATRIM_LIQ")),
    )


def comparar_atomicidade_e_log(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_base: Path | str = PASTA_BASE_PADRAO,
    limite_cnpjs: int = 200,
) -> dict[str, object]:
    """Executa overwrite falho em Parquet vs. Delta e inspeciona _delta_log e historico."""
    raiz = Path(pasta_base)
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True, exist_ok=True)

    df_cvm = carregar_cvm_delta(spark, caminho_csv)
    df_recorte, datas = extrair_recorte_datas(df_cvm, limite_cnpjs=limite_cnpjs)

    df_v0 = df_recorte.filter(F.col("DT_COMPTC") == F.lit(datas[0]).cast("date")).cache()
    n_v0 = df_v0.count()

    pasta_parquet = raiz / "tabela_parquet"
    pasta_delta = raiz / "tabela_delta"

    df_v0.write.mode("overwrite").parquet(str(pasta_parquet))
    df_v0.write.format("delta").mode("overwrite").save(str(pasta_delta))

    # Simula falha no meio de um overwrite sobre os dois destinos
    df_falho = _provocar_falha_overwrite(df_v0.repartition(2))

    erro_parquet = ""
    try:
        df_falho.write.mode("overwrite").parquet(str(pasta_parquet))
    except Exception as exc:
        erro_parquet = _extrair_condicao_erro(exc)

    erro_delta = ""
    try:
        df_falho.write.format("delta").mode("overwrite").save(str(pasta_delta))
    except Exception as exc:
        erro_delta = _extrair_condicao_erro(exc)

    # Verifica estado em disco apos o job falhar nos dois formatos
    try:
        parquet_pos_falha = spark.read.parquet(str(pasta_parquet)).count()
    except Exception as exc:
        parquet_pos_falha = f"ERRO: {str(exc).splitlines()[0]}"

    delta_pos_falha = spark.read.format("delta").load(str(pasta_delta)).count()

    # Segunda gravacao valida (version 1) no Delta: adiciona ou atualiza lote do segundo dia
    data_v1 = datas[1] if len(datas) > 1 else datas[0]
    df_v1 = df_recorte.filter(F.col("DT_COMPTC") == F.lit(data_v1).cast("date"))
    df_v1.write.format("delta").mode("overwrite").save(str(pasta_delta))
    n_v1 = spark.read.format("delta").load(str(pasta_delta)).count()

    log_dir = pasta_delta / "_delta_log"
    arquivos_json = sorted(p.name for p in log_dir.glob("*.json"))
    acoes_v0: list[str] = []
    for linha in (log_dir / arquivos_json[0]).read_text(encoding="utf-8").splitlines():
        if linha.strip():
            chaves = list(json.loads(linha).keys())
            acoes_v0.extend(chaves)

    historico = [
        {
            "version": r["version"],
            "operation": r["operation"],
            "metrics": dict(r["operationMetrics"] or {}),
        }
        for r in DeltaTable.forPath(spark, str(pasta_delta))
        .history()
        .select("version", "operation", "operationMetrics")
        .orderBy("version")
        .collect()
    ]

    df_v0.unpersist()
    return {
        "datas": datas,
        "linhas_v0": n_v0,
        "linhas_v1": n_v1,
        "erro_parquet": erro_parquet,
        "erro_delta": erro_delta,
        "parquet_pos_falha": parquet_pos_falha,
        "delta_pos_falha": delta_pos_falha,
        "arquivos_delta_log": arquivos_json,
        "acoes_commit_0": acoes_v0,
        "historico": historico,
    }


def main() -> None:
    spark = criar_sessao_delta("cap12_ex01_acid", master="local[2]", memoria_driver="512m")
    try:
        res = comparar_atomicidade_e_log(spark)
        print(f"Datas do recorte: {res['datas']} | linhas_v0={res['linhas_v0']} | linhas_v1={res['linhas_v1']}")
        print(f"Erro no overwrite Parquet: {res['erro_parquet']}")
        print(f"Erro no overwrite Delta  : {res['erro_delta']}")
        print(f"Leitura Parquet apos falha: {res['parquet_pos_falha']}")
        print(f"Leitura Delta apos falha  : {res['delta_pos_falha']} (versao 0 intacta!)")
        print(f"Arquivos em _delta_log/: {res['arquivos_delta_log']}")
        print(f"Acoes gravadas em {res['arquivos_delta_log'][0]}: {res['acoes_commit_0']}")
        print("--- DESCRIBE HISTORY ---")
        for h in res["historico"]:
            print(
                f"  v{h['version']} | op={h['operation']} | "
                f"numFiles={h['metrics'].get('numFiles')} | numOutputRows={h['metrics'].get('numOutputRows')}"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
