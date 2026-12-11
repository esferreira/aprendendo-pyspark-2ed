"""Exemplo 2 do Cap. 14: Vilao 2 — Data skew em Join (AQE skewJoin) e em groupBy (salting)."""

from __future__ import annotations

import argparse
from pathlib import Path
import statistics
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap14_viloes_performance.exemplos._comum_cap14 import (
    capturar_plano_executado,
    listar_tasks_stage,
    stages_por_descricao,
    ui_url_e_app_id,
)


def gerar_dados_enviesados(
    spark: SparkSession,
    total_linhas: int = 300_000,
) -> tuple[DataFrame, DataFrame]:
    """Gera base onde ~85% das linhas concentram-se na chave CHAVE_QUENTE."""
    df_fatos = (
        spark.range(0, total_linhas, numPartitions=8)
        .withColumn(
            "chave",
            F.when((F.col("id") % 100) < 85, F.lit("CHAVE_QUENTE")).otherwise(
                F.concat(F.lit("CHAVE_"), F.lpad(((F.col("id") % 99) + 1).cast("string"), 2, "0"))
            ),
        )
        .withColumn("id_evento", (F.col("id") % 150_000))
        .withColumn("valor", ((F.col("id") % 1000) + 1).cast("double"))
        .withColumn(
            "payload",
            F.concat(F.lit("EVT_"), F.lpad((F.col("id") % 500).cast("string"), 4, "0"), F.lit("_" * 96)),
        )
    )
    df_chaves = (
        spark.range(0, 100, numPartitions=2)
        .withColumn(
            "chave",
            F.when(F.col("id") == 0, F.lit("CHAVE_QUENTE")).otherwise(
                F.concat(F.lit("CHAVE_"), F.lpad(F.col("id").cast("string"), 2, "0"))
            ),
        )
        .withColumn(
            "segmento",
            F.when(F.col("id") == 0, F.lit("VIP_CONCENTRADO")).otherwise(
                F.concat(F.lit("SEG_"), (F.col("id") % 5).cast("string"))
            ),
        )
        .withColumn("desc_chave", F.concat(F.lit("DIM_"), F.col("chave"), F.lit("_" * 40)))
        .drop("id")
    )
    return df_fatos, df_chaves


def _metricas_tasks_stage(
    spark: SparkSession,
    prefixo_desc: str,
    escolher_por_pior_skew: bool = False,
) -> dict[str, object]:
    stages = stages_por_descricao(spark, prefixo_desc)
    stages_shuffle = [st for st in stages if int(st.get("shuffleReadBytes", 0) or 0) > 0]
    candidatos = stages_shuffle or stages
    if not escolher_por_pior_skew:
        alvo = max(candidatos, key=lambda s: int(s.get("shuffleReadBytes", 0) or 0))
        tasks = listar_tasks_stage(spark, int(alvo["stageId"]))
    else:
        melhor_alvo = candidatos[0]
        melhor_tasks: list[dict[str, object]] = []
        maior_pico = -1
        for st in candidatos:
            ts = listar_tasks_stage(spark, int(st["stageId"]))
            pico = max(
                (
                    int((t.get("taskMetrics") or {}).get("shuffleReadMetrics", {}).get("recordsRead", 0) or 0)
                    for t in ts
                ),
                default=0,
            )
            if pico > maior_pico:
                maior_pico = pico
                melhor_alvo = st
                melhor_tasks = ts
        alvo = melhor_alvo
        tasks = melhor_tasks
    stage_id = int(alvo["stageId"])
    registros = [
        int((t.get("taskMetrics") or {}).get("shuffleReadMetrics", {}).get("recordsRead", 0) or 0)
        for t in tasks
    ]
    bytes_read = [
        int((t.get("taskMetrics") or {}).get("shuffleReadMetrics", {}).get("remoteBytesRead", 0) or 0)
        + int((t.get("taskMetrics") or {}).get("shuffleReadMetrics", {}).get("localBytesRead", 0) or 0)
        for t in tasks
    ]
    duracoes = [int(t.get("duration", 0) or 0) for t in tasks]
    max_rec = max(registros) if registros else 0
    med_rec = statistics.median(registros) if registros else 0
    return {
        "stage_id": stage_id,
        "num_tasks": int(alvo.get("numTasks", len(tasks))),
        "max_records": int(max_rec),
        "mediana_records": round(float(med_rec), 1),
        "razao_max_mediana": round(max_rec / max(med_rec, 1.0), 1),
        "max_bytes": int(max(bytes_read)) if bytes_read else 0,
        "max_duracao_ms": int(max(duracoes)) if duracoes else 0,
    }


def demonstrar_skew_aqe_e_salting(
    spark: SparkSession,
    total_linhas: int = 300_000,
    num_salts: int = 8,
) -> dict[str, object]:
    """Mede skew real por task e compara AQE skewJoin (em join) + salting 2 fases (em count_distinct)."""
    orig_bcast = spark.conf.get("spark.sql.autoBroadcastJoinThreshold", "10485760")
    orig_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    orig_skew = spark.conf.get("spark.sql.adaptive.skewJoin.enabled", "true")
    orig_skew_fac = spark.conf.get("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
    orig_skew_thr = spark.conf.get("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256m")
    orig_adv = spark.conf.get("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64m")
    orig_min_part = spark.conf.get("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1m")
    orig_parts = spark.conf.get("spark.sql.shuffle.partitions", "200")
    try:
        df_fatos, df_chaves = gerar_dados_enviesados(spark, total_linhas=total_linhas)
        df_fatos = df_fatos.cache()
        df_chaves = df_chaves.cache()
        qtd_linhas = df_fatos.count()
        df_chaves.count()

        # Parte A: Data Skew em SortMergeJoin — AQE OFF vs AQE skewJoin ON
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.shuffle.partitions", "16")

        spark.conf.set("spark.sql.adaptive.enabled", "false")
        desc_sem_aqe = "Cap14 Ex02 - Join Skew AQE OFF"
        spark.sparkContext.setJobDescription(desc_sem_aqe)
        q_join_off = (
            df_fatos.join(df_chaves, on="chave", how="inner")
            .agg(
                F.count("*").alias("linhas"),
                F.sum(F.length("payload") + F.length("desc_chave")).alias("soma_len"),
            )
        )
        t0 = time.perf_counter()
        res_off = q_join_off.collect()
        tempo_join_off = round(time.perf_counter() - t0, 3)
        stats_join_off = _metricas_tasks_stage(spark, desc_sem_aqe)

        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2")
        spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "131072")
        spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "524288")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1024")
        desc_com_aqe = "Cap14 Ex02 - Join Skew AQE ON (skewJoin)"
        spark.sparkContext.setJobDescription(desc_com_aqe)
        q_join_on = (
            df_fatos.join(df_chaves, on="chave", how="inner")
            .agg(
                F.count("*").alias("linhas"),
                F.sum(F.length("payload") + F.length("desc_chave")).alias("soma_len"),
            )
        )
        t0 = time.perf_counter()
        res_on = q_join_on.collect()
        tempo_join_on = round(time.perf_counter() - t0, 3)
        plano_join_on = capturar_plano_executado(q_join_on)
        stats_join_on = _metricas_tasks_stage(spark, desc_com_aqe)

        # Parte B: Salting manual (replicacao da dimensao N vezes) para casos em que AQE/broadcast nao se aplicam
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.shuffle.partitions", "16")

        desc_sem_salt = "Cap14 Ex02 - Join Skew SEM salting (AQE OFF)"
        spark.sparkContext.setJobDescription(desc_sem_salt)
        q_sem_salt = (
            df_fatos.join(df_chaves, on="chave", how="inner")
            .groupBy("chave")
            .agg(
                F.count("*").alias("qtd"),
                F.round(F.sum("valor"), 2).alias("soma_valor"),
                F.sum(F.length("payload") + F.length("desc_chave")).alias("soma_len"),
            )
        )
        t0 = time.perf_counter()
        linhas_sem_salt = sorted(q_sem_salt.collect(), key=lambda r: str(r["chave"]))
        tempo_sem_salt = round(time.perf_counter() - t0, 3)
        stats_sem_salt = _metricas_tasks_stage(spark, desc_sem_salt, escolher_por_pior_skew=True)

        desc_com_salt = "Cap14 Ex02 - Join Skew COM salting (8 baldes)"
        spark.sparkContext.setJobDescription(desc_com_salt)
        df_fatos_salt = df_fatos.withColumn("_salt", F.pmod(F.col("id"), F.lit(num_salts)))
        df_chaves_rep = df_chaves.withColumn(
            "_salt", F.explode(F.sequence(F.lit(0), F.lit(num_salts - 1)))
        )
        q_com_salt = (
            df_fatos_salt.join(df_chaves_rep, on=["chave", "_salt"], how="inner")
            .groupBy("chave")
            .agg(
                F.count("*").alias("qtd"),
                F.round(F.sum("valor"), 2).alias("soma_valor"),
                F.sum(F.length("payload") + F.length("desc_chave")).alias("soma_len"),
            )
        )
        t0 = time.perf_counter()
        linhas_com_salt = sorted(q_com_salt.collect(), key=lambda r: str(r["chave"]))
        tempo_com_salt = round(time.perf_counter() - t0, 3)
        stats_com_salt = _metricas_tasks_stage(spark, desc_com_salt, escolher_por_pior_skew=True)

        spark.sparkContext.setJobDescription("")
        df_fatos.unpersist()
        df_chaves.unpersist()

        totais_join_iguais = res_off[0]["linhas"] == res_on[0]["linhas"] == qtd_linhas
        totais_salt_iguais = len(linhas_sem_salt) == len(linhas_com_salt) and all(
            a["chave"] == b["chave"]
            and int(a["qtd"]) == int(b["qtd"])
            and abs(float(a["soma_valor"]) - float(b["soma_valor"])) < 1e-2
            for a, b in zip(linhas_sem_salt, linhas_com_salt)
        )

        return {
            "total_linhas": int(qtd_linhas),
            "tempo_join_off_s": tempo_join_off,
            "tempo_join_on_s": tempo_join_on,
            "skew_detectado_aqe": ("isSkew=true" in plano_join_on) or ("skew" in plano_join_on.lower()),
            "stats_join_sem_aqe": stats_join_off,
            "stats_join_com_aqe": stats_join_on,
            "tempo_sem_salt_s": tempo_sem_salt,
            "tempo_com_salt_s": tempo_com_salt,
            "stats_sem_salt": stats_sem_salt,
            "stats_com_salt": stats_com_salt,
            "totais_join_iguais": bool(totais_join_iguais),
            "totais_salt_iguais": bool(totais_salt_iguais),
            "plano_join_aqe_trecho": "\n".join(plano_join_on.splitlines()[:12]),
        }
    finally:
        spark.sparkContext.setJobDescription("")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", orig_bcast)
        spark.conf.set("spark.sql.adaptive.enabled", orig_aqe)
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", orig_skew)
        spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", orig_skew_fac)
        spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", orig_skew_thr)
        spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", orig_adv)
        spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", orig_min_part)
        spark.conf.set("spark.sql.shuffle.partitions", orig_parts)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Exemplo 2 Cap. 14: Data Skew + AQE + Salting.")
    parser.add_argument("--manter-ui", action="store_true")
    parser.add_argument("--esperar-segundos", type=float, default=0.0)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    spark = criar_sessao("cap14_ex02_data_skew", master="local[2]", particoes_shuffle=16)
    try:
        res = demonstrar_skew_aqe_e_salting(spark)
        s_off = res["stats_join_sem_aqe"]
        s_on = res["stats_join_com_aqe"]
        g_sem = res["stats_sem_salt"]
        g_com = res["stats_com_salt"]
        print(f"Base sintetica enviesada: {res['total_linhas']} linhas (~85% em CHAVE_QUENTE)")
        print("Parte A — Skew no SortMergeJoin (AQE OFF vs. AQE skewJoin):")
        print(
            f"  AQE OFF -> stage={s_off['stage_id']} | tasks={s_off['num_tasks']} | "
            f"max_records={s_off['max_records']} vs mediana={s_off['mediana_records']} "
            f"(razao={s_off['razao_max_mediana']}x) | tempo={res['tempo_join_off_s']:.3f} s"
        )
        print(
            f"  AQE ON  -> stage={s_on['stage_id']} | tasks={s_on['num_tasks']} | "
            f"max_records={s_on['max_records']} vs mediana={s_on['mediana_records']} "
            f"(razao={s_on['razao_max_mediana']}x) | skewJoin_ativo={res['skew_detectado_aqe']} | "
            f"tempo={res['tempo_join_on_s']:.3f} s"
        )
        print("Parte B — Salting manual em Join enviesado (AQE OFF, 8 baldes):")
        print(
            f"  Sem salting -> stage={g_sem['stage_id']} | max_records={g_sem['max_records']} vs "
            f"mediana={g_sem['mediana_records']} (razao={g_sem['razao_max_mediana']}x) | "
            f"tempo={res['tempo_sem_salt_s']:.3f} s"
        )
        print(
            f"  Com salting -> stage={g_com['stage_id']} | max_records={g_com['max_records']} vs "
            f"mediana={g_com['mediana_records']} (razao={g_com['razao_max_mediana']}x) | "
            f"tempo={res['tempo_com_salt_s']:.3f} s"
        )
        print(
            f"Totais identicos (join={res['totais_join_iguais']}, salting={res['totais_salt_iguais']})"
        )
        ui_url, _ = ui_url_e_app_id(spark)
        if args.esperar_segundos > 0:
            print(
                f"\nSpark UI ativa em {ui_url}/stages/stage/?id={s_off['stage_id']}&attempt=0 "
                f"(aguardando {args.esperar_segundos:.0f} s)...",
                flush=True,
            )
            time.sleep(args.esperar_segundos)
        elif args.manter_ui:
            print(f"\nSpark UI ativa em {ui_url}. Pressione Enter para encerrar...", flush=True)
            input()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
