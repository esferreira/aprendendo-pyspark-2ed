"""Exemplo 4 do Cap. 13: Leitura programatica das abas SQL e Stages na Spark UI real."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import urllib.request

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap13_lendo_o_plano.exemplos._comum_cap13 import carregar_cvm_cap13


def _get_json(url: str) -> list[dict[str, object]]:
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def coletar_metricas_spark_ui(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
) -> dict[str, object]:
    """Executa agregacoes com AQE OFF e ON e consulta a API REST /stages e /sql da Spark UI."""
    orig_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    orig_parts = spark.conf.get("spark.sql.shuffle.partitions", "200")
    try:
        df_cvm = carregar_cvm_cap13(spark, caminho_csv)
        df_base = df_cvm.select("DT_COMPTC", "VL_PATRIM_LIQ").cache()
        df_base.count()

        spark.sparkContext.setJobDescription("Cap13 - Agregacao AQE OFF (100 particoes)")
        spark.conf.set("spark.sql.shuffle.partitions", "100")
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        df_base.groupBy("DT_COMPTC").agg(F.sum("VL_PATRIM_LIQ")).collect()

        spark.sparkContext.setJobDescription("Cap13 - Agregacao AQE ON (100 -> coalesced)")
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        df_base.groupBy("DT_COMPTC").agg(F.sum("VL_PATRIM_LIQ")).collect()
        spark.sparkContext.setJobDescription("")
        df_base.unpersist()

        ui_url = (spark.sparkContext.uiWebUrl or "").rstrip("/")
        app_id = spark.sparkContext.applicationId

        stages_resumo: list[dict[str, object]] = []
        sql_resumo: list[dict[str, object]] = []
        if ui_url:
            stages = _get_json(f"{ui_url}/api/v1/applications/{app_id}/stages")
            for st in sorted(stages, key=lambda x: int(x.get("stageId", 0))):
                if st.get("status") == "SKIPPED":
                    continue
                stages_resumo.append(
                    {
                        "stageId": st.get("stageId"),
                        "numTasks": st.get("numTasks"),
                        "shuffleReadBytes": st.get("shuffleReadBytes", 0),
                        "shuffleWriteBytes": st.get("shuffleWriteBytes", 0),
                        "executorRunTimeMs": st.get("executorRunTime", 0),
                        "description": st.get("description") or st.get("name"),
                    }
                )
            sqls = _get_json(f"{ui_url}/api/v1/applications/{app_id}/sql")
            for q in sorted(sqls, key=lambda x: int(x.get("id", 0))):
                sql_resumo.append(
                    {
                        "id": q.get("id"),
                        "status": q.get("status"),
                        "durationMs": q.get("duration"),
                        "description": q.get("description"),
                    }
                )

        return {
            "ui_url": ui_url,
            "app_id": app_id,
            "stages": stages_resumo,
            "sqls": sql_resumo,
        }
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", orig_aqe)
        spark.conf.set("spark.sql.shuffle.partitions", orig_parts)


def main() -> None:
    spark = criar_sessao("cap13_ex04_spark_ui", master="local[2]", particoes_shuffle=4)
    try:
        res = coletar_metricas_spark_ui(spark)
        print(f"Spark UI URL : {res['ui_url']} | App ID: {res['app_id']}")
        print("\n--- Aba SQL/DataFrame (/api/v1/.../sql) ---")
        for q in res["sqls"]:
            print(f"  query id={q['id']} | status={q['status']} | duracao={q['durationMs']} ms | desc={q['description']}")
        print("\n--- Aba Stages (/api/v1/.../stages) — stages nao pulados ---")
        for st in res["stages"]:
            print(
                f"  stage {st['stageId']} | tasks={st['numTasks']:>3} | "
                f"shuffle_read={st['shuffleReadBytes']:>6} B | shuffle_write={st['shuffleWriteBytes']:>6} B | "
                f"tempo_exec={st['executorRunTimeMs']:>4} ms | {st['description']}"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
