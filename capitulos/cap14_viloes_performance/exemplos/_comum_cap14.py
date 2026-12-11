"""Helpers compartilhados para inspecao de planos, dados CVM e Spark UI REST no Cap. 14."""

from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import re
import sys
import time
import urllib.error
import urllib.request

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import DataFrame, SparkSession

from capitulos.cap11_formatos_e_fontes.exemplos.ex01_formatos_csv_json_parquet_orc import (
    carregar_cvm_ou_amostra,
)


def carregar_cvm_cap14(spark: SparkSession, caminho_csv: Path | str | None = None) -> DataFrame:
    """Carrega dados reais da CVM (ou amostra sintetica) com schema tipado."""
    return carregar_cvm_ou_amostra(spark, caminho_csv)


def capturar_plano(df: DataFrame, mode: str = "formatted") -> str:
    """Retorna o texto de df.explain(mode=...) sem imprimir no stdout."""
    spark = df.sparkSession
    jvm = spark._jvm
    if jvm is not None:
        try:
            explain_mode = jvm.org.apache.spark.sql.execution.ExplainMode.fromString(mode)
            return str(df._jdf.queryExecution().explainString(explain_mode))
        except Exception:
            pass

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode=mode)
    return buf.getvalue()


def capturar_plano_executado(df: DataFrame) -> str:
    """Retorna o plano fisico apos a acao (executedPlan().toString())."""
    return str(df._jdf.queryExecution().executedPlan().toString())


def contar_exchanges_final(plano: str) -> int:
    """Conta ocorrencias de Exchange de shuffle apenas no Final Plan (ignora BroadcastExchange)."""
    trecho_final = plano.split("+- == Initial Plan ==")[0]
    return len(re.findall(r"\bExchange\b", trecho_final))


def get_json_resiliente(
    url: str,
    tentativas: int = 5,
    timeout_s: float = 30.0,
) -> list[dict[str, object]] | dict[str, object]:
    """Consulta endpoint REST da Spark UI ignorando proxies de ambiente com retentativas."""
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    ultimo_erro: Exception | None = None
    for tentativa in range(1, tentativas + 1):
        try:
            with opener.open(url, timeout=timeout_s) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            ultimo_erro = exc
            if tentativa < tentativas:
                time.sleep(1.5 * tentativa)
    assert ultimo_erro is not None
    raise ultimo_erro


def ui_url_e_app_id(spark: SparkSession) -> tuple[str, str]:
    """Retorna (ui_url, app_id) da SparkSession ativa."""
    ui_url = (spark.sparkContext.uiWebUrl or "").rstrip("/")
    app_id = spark.sparkContext.applicationId
    return ui_url, app_id


def listar_stages(spark: SparkSession) -> list[dict[str, object]]:
    """Retorna todos os stages da Spark UI ordenados por stageId."""
    ui_url, app_id = ui_url_e_app_id(spark)
    if not ui_url:
        return []
    dados = get_json_resiliente(f"{ui_url}/api/v1/applications/{app_id}/stages")
    assert isinstance(dados, list)
    return sorted(dados, key=lambda s: int(s.get("stageId", 0)))


def stages_por_descricao(spark: SparkSession, prefixo_desc: str) -> list[dict[str, object]]:
    """Filtra stages nao pulados cuja descricao contem prefixo_desc."""
    return [
        st
        for st in listar_stages(spark)
        if st.get("status") != "SKIPPED" and prefixo_desc in str(st.get("description") or "")
    ]


def listar_tasks_stage(spark: SparkSession, stage_id: int, attempt_id: int = 0) -> list[dict[str, object]]:
    """Lista metricas individuais de tasks de um stage especifico via REST."""
    ui_url, app_id = ui_url_e_app_id(spark)
    if not ui_url:
        return []
    dados = get_json_resiliente(
        f"{ui_url}/api/v1/applications/{app_id}/stages/{stage_id}/{attempt_id}/taskList?length=500"
    )
    assert isinstance(dados, list)
    return dados


def listar_storage(spark: SparkSession) -> list[dict[str, object]]:
    """Consulta a aba Storage (/api/v1/.../storage/rdd) da Spark UI."""
    ui_url, app_id = ui_url_e_app_id(spark)
    if not ui_url:
        return []
    dados = get_json_resiliente(f"{ui_url}/api/v1/applications/{app_id}/storage/rdd")
    assert isinstance(dados, list)
    return dados
