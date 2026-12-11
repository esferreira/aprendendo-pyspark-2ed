"""Exemplo 3 do Cap. 14: Vilao 3 — Spill para memoria e disco sob pressao de memoria."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import PASTA_CONF_PADRAO
from capitulos.cap14_viloes_performance.exemplos._comum_cap14 import (
    stages_por_descricao,
    ui_url_e_app_id,
)


def _criar_sessao_memoria_restrita() -> SparkSession:
    """Cria sessao com heap enxuto (512m) e execution memory limitada para reproduzir spill sem OOM."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    if PASTA_CONF_PADRAO.exists():
        os.environ.setdefault("SPARK_CONF_DIR", str(PASTA_CONF_PADRAO))

    sessao = (
        SparkSession.builder.appName("cap14_ex03_spill")
        .master("local[2]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.memory", "512m")
        .config("spark.memory.fraction", "0.10")
        .config("spark.memory.storageFraction", "0.20")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    sessao.sparkContext.setLogLevel("ERROR")
    return sessao


def _somar_spill_stages(spark: SparkSession, prefixo_desc: str) -> dict[str, int]:
    stages = stages_por_descricao(spark, prefixo_desc)
    mem_sp = sum(int(st.get("memoryBytesSpilled", 0) or 0) for st in stages)
    disk_sp = sum(int(st.get("diskBytesSpilled", 0) or 0) for st in stages)
    shuf_w = sum(int(st.get("shuffleWriteBytes", 0) or 0) for st in stages)
    stage_ids = [int(st["stageId"]) for st in stages]
    return {
        "stage_id_principal": max(stage_ids) if stage_ids else -1,
        "memory_bytes_spilled": mem_sp,
        "disk_bytes_spilled": disk_sp,
        "shuffle_write_bytes": shuf_w,
    }


def comparar_com_e_sem_spill(
    spark: SparkSession,
    total_linhas: int = 240_000,
    largura_payload: int = 320,
) -> dict[str, object]:
    """Compara sort global em 1 particao com coluna larga (causa spill) vs. 16 particoes sem payload."""
    orig_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    orig_parts = spark.conf.get("spark.sql.shuffle.partitions", "200")
    try:
        df_base = (
            spark.range(0, total_linhas, numPartitions=4)
            .withColumn("chave", (F.col("id") % 5000).cast("int"))
            .withColumn("valor", ((F.col("id") * 7919) % 1_000_000).cast("double"))
            .withColumn(
                "payload",
                F.concat(
                    F.lpad((F.col("id") % 997).cast("string"), 4, "0"),
                    F.lit("_" * largura_payload),
                ),
            )
        )

        # Vilao: traz coluna larga nao usada ate sort global em 1 particao
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.shuffle.partitions", "1")
        desc_spill = "Cap14 Ex03 - Sort largo 1 particao (COM spill)"
        spark.sparkContext.setJobDescription(desc_spill)
        t0 = time.perf_counter()
        (
            df_base.repartition(1)
            .sortWithinPartitions(F.desc("valor"), "chave", "payload")
            .write.format("noop")
            .mode("overwrite")
            .save()
        )
        tempo_spill = round(time.perf_counter() - t0, 3)
        stats_spill = _somar_spill_stages(spark, desc_spill)

        # Mitigacao: poda coluna larga antes do sort + paralelismo em 16 particoes
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.shuffle.partitions", "16")
        desc_limpo = "Cap14 Ex03 - Sort enxuto 16 particoes (SEM spill)"
        spark.sparkContext.setJobDescription(desc_limpo)
        t0 = time.perf_counter()
        (
            df_base.select("id", "chave", "valor")
            .repartition(16, "chave")
            .sortWithinPartitions(F.desc("valor"), "chave")
            .write.format("noop")
            .mode("overwrite")
            .save()
        )
        tempo_limpo = round(time.perf_counter() - t0, 3)
        stats_limpo = _somar_spill_stages(spark, desc_limpo)
        spark.sparkContext.setJobDescription("")

        return {
            "total_linhas": int(total_linhas),
            "tempo_spill_s": tempo_spill,
            "tempo_limpo_s": tempo_limpo,
            "stage_spill_id": stats_spill["stage_id_principal"],
            "memory_bytes_spilled_vilao": stats_spill["memory_bytes_spilled"],
            "disk_bytes_spilled_vilao": stats_spill["disk_bytes_spilled"],
            "memory_bytes_spilled_enxuto": stats_limpo["memory_bytes_spilled"],
            "disk_bytes_spilled_enxuto": stats_limpo["disk_bytes_spilled"],
        }
    finally:
        spark.sparkContext.setJobDescription("")
        spark.conf.set("spark.sql.adaptive.enabled", orig_aqe)
        spark.conf.set("spark.sql.shuffle.partitions", orig_parts)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Exemplo 3 Cap. 14: Spill em memoria e disco.")
    parser.add_argument("--manter-ui", action="store_true")
    parser.add_argument("--esperar-segundos", type=float, default=0.0)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    spark = _criar_sessao_memoria_restrita()
    try:
        res = comparar_com_e_sem_spill(spark)
        print(f"Linhas ordenadas: {res['total_linhas']}")
        print(
            f"Vilao (1 particao + payload largo)   : tempo={res['tempo_spill_s']:.3f} s | "
            f"memoryBytesSpilled={res['memory_bytes_spilled_vilao']} B | "
            f"diskBytesSpilled={res['disk_bytes_spilled_vilao']} B"
        )
        print(
            f"Mitigacao (16 particoes + sem payload): tempo={res['tempo_limpo_s']:.3f} s | "
            f"memoryBytesSpilled={res['memory_bytes_spilled_enxuto']} B | "
            f"diskBytesSpilled={res['disk_bytes_spilled_enxuto']} B"
        )
        ui_url, _ = ui_url_e_app_id(spark)
        if args.esperar_segundos > 0:
            print(
                f"\nSpark UI ativa em {ui_url}/stages/stage/?id={res['stage_spill_id']}&attempt=0 "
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
