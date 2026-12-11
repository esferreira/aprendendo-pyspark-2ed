"""Exemplo 4 do Cap. 14: Viloes 4 e 5 — Particoes (escassez/excesso) e ciclo de cache/persist/unpersist."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark import StorageLevel
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap14_viloes_performance.exemplos._comum_cap14 import (
    carregar_cvm_cap14,
    listar_storage,
    stages_por_descricao,
    ui_url_e_app_id,
)


def demonstrar_particoes_e_cache(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    manter_cache_final: bool = False,
) -> dict[str, object]:
    """Mede efeito do numero de particoes e audita cache() lazy, reuso e unpersist() na aba Storage."""
    orig_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    orig_parts = spark.conf.get("spark.sql.shuffle.partitions", "200")
    df_base = None
    df_lazy = None
    df_reuso = None
    try:
        # Parte A — Numero de particoes (1 vs 4 vs 200) sobre dados CVM em memoria
        df_base = (
            carregar_cvm_cap14(spark, caminho_csv)
            .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST")
            .cache()
        )
        linhas_cvm = df_base.count()

        resultados_parts: dict[int, dict[str, object]] = {}
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        for n_parts in (1, 4, 200):
            spark.conf.set("spark.sql.shuffle.partitions", str(n_parts))
            desc = f"Cap14 Ex04 - Particoes={n_parts}"
            spark.sparkContext.setJobDescription(desc)
            t0 = time.perf_counter()
            df_base.groupBy("DT_COMPTC").agg(F.sum("VL_PATRIM_LIQ")).collect()
            dur = round(time.perf_counter() - t0, 3)
            stgs = stages_por_descricao(spark, desc)
            consumer = max(stgs, key=lambda s: int(s.get("numTasks", 0) or 0))
            resultados_parts[n_parts] = {
                "tempo_s": dur,
                "num_tasks_consumidor": int(consumer.get("numTasks", 0) or 0),
                "executor_run_time_ms": int(consumer.get("executorRunTime", 0) or 0),
            }

        df_base.unpersist(blocking=True)
        df_base = None

        # Parte B — Ciclo completo de cache(), persist() e unpersist() via aba Storage (/storage/rdd)
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.shuffle.partitions", "8")

        # 1) Uso unico SEM cache (nenhum cache ativo antes da leitura)
        df_sem_cache = carregar_cvm_cap14(spark, caminho_csv).select(
            "CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST"
        )
        t0 = time.perf_counter()
        df_sem_cache.filter(F.col("VL_PATRIM_LIQ") >= 1e9).count()
        tempo_1_uso_sem_cache = round(time.perf_counter() - t0, 3)

        # 2) cache() e preguicoso: antes da acao nao existe nada na aba Storage
        df_lazy = (
            carregar_cvm_cap14(spark, caminho_csv)
            .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST")
            .cache()
        )
        storage_antes_acao = listar_storage(spark)

        # Custo de materializar cache() em 1 uso unico (paga gravacao sem reuso)
        t0 = time.perf_counter()
        df_lazy.filter(F.col("VL_PATRIM_LIQ") >= 1e9).count()
        tempo_1_uso_com_cache = round(time.perf_counter() - t0, 3)
        df_lazy.unpersist(blocking=True)
        df_lazy = None

        # 3) Reuso real (4 acoes) sem cache vs. com persist(StorageLevel.MEMORY_AND_DISK)
        df_sem = carregar_cvm_cap14(spark, caminho_csv).select(
            "CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST"
        )
        t0 = time.perf_counter()
        _ = df_sem.count()
        _ = df_sem.agg(F.sum("VL_PATRIM_LIQ")).collect()
        _ = df_sem.groupBy("DT_COMPTC").count().collect()
        _ = df_sem.filter(F.col("NR_COTST") >= 100).count()
        tempo_4_usos_sem_cache = round(time.perf_counter() - t0, 3)

        df_reuso = (
            carregar_cvm_cap14(spark, caminho_csv)
            .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST")
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        nivel_cache = str(df_reuso.storageLevel)
        t0 = time.perf_counter()
        _ = df_reuso.count()
        _ = df_reuso.agg(F.sum("VL_PATRIM_LIQ")).collect()
        _ = df_reuso.groupBy("DT_COMPTC").count().collect()
        _ = df_reuso.filter(F.col("NR_COTST") >= 100).count()
        tempo_4_usos_com_cache = round(time.perf_counter() - t0, 3)

        storage_ativo = listar_storage(spark)
        mem_usada_ativo = sum(int(r.get("memoryUsed", 0) or 0) for r in storage_ativo)
        particoes_em_cache = sum(int(r.get("numCachedPartitions", 0) or 0) for r in storage_ativo)

        if not manter_cache_final:
            df_reuso.unpersist(blocking=True)
            df_reuso = None
            storage_apos_unpersist = listar_storage(spark)
            mem_apos_unpersist = sum(int(r.get("memoryUsed", 0) or 0) for r in storage_apos_unpersist)
        else:
            mem_apos_unpersist = -1

        return {
            "linhas_cvm": int(linhas_cvm),
            "particoes": resultados_parts,
            "rdds_storage_antes_acao": len(storage_antes_acao),
            "storage_level": nivel_cache,
            "tempo_1_uso_sem_cache_s": tempo_1_uso_sem_cache,
            "tempo_1_uso_com_cache_s": tempo_1_uso_com_cache,
            "tempo_4_usos_sem_cache_s": tempo_4_usos_sem_cache,
            "tempo_4_usos_com_cache_s": tempo_4_usos_com_cache,
            "rdds_storage_ativo": len(storage_ativo),
            "particoes_em_cache": int(particoes_em_cache),
            "memoria_cache_bytes": int(mem_usada_ativo),
            "memoria_apos_unpersist_bytes": int(mem_apos_unpersist),
        }
    finally:
        spark.sparkContext.setJobDescription("")
        if df_base is not None:
            df_base.unpersist(blocking=True)
        if df_lazy is not None:
            df_lazy.unpersist(blocking=True)
        if df_reuso is not None and not manter_cache_final:
            df_reuso.unpersist(blocking=True)
        spark.conf.set("spark.sql.adaptive.enabled", orig_aqe)
        spark.conf.set("spark.sql.shuffle.partitions", orig_parts)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Exemplo 4 Cap. 14: Particoes e ciclo de Cache.")
    parser.add_argument("--manter-ui", action="store_true")
    parser.add_argument("--esperar-segundos", type=float, default=0.0)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    manter = args.manter_ui or args.esperar_segundos > 0
    spark = criar_sessao("cap14_ex04_particoes_cache", master="local[2]", particoes_shuffle=8)
    try:
        res = demonstrar_particoes_e_cache(spark, manter_cache_final=manter)
        print(f"Base CVM: {res['linhas_cvm']} linhas (master=local[2])")
        print("Parte A — Efeito de spark.sql.shuffle.partitions (AQE OFF):")
        for n_parts, info in res["particoes"].items():
            print(
                f"  particoes={n_parts:>3} -> tasks={info['num_tasks_consumidor']:>3} | "
                f"executorRunTime={info['executor_run_time_ms']:>4} ms | tempo={info['tempo_s']:.3f} s"
            )
        print("Parte B — Ciclo cache()/persist()/unpersist() na aba Storage:")
        print(f"  Storage antes da 1a acao (cache lazy): {res['rdds_storage_antes_acao']} RDD(s)")
        print(f"  StorageLevel do persist()            : {res['storage_level']}")
        print(
            f"  1 uso apenas  -> sem cache={res['tempo_1_uso_sem_cache_s']:.3f} s vs. "
            f"com cache={res['tempo_1_uso_com_cache_s']:.3f} s"
        )
        print(
            f"  4 usos reais  -> sem cache={res['tempo_4_usos_sem_cache_s']:.3f} s vs. "
            f"com cache={res['tempo_4_usos_com_cache_s']:.3f} s"
        )
        print(
            f"  Storage ativo -> RDDs={res['rdds_storage_ativo']} | "
            f"particoes={res['particoes_em_cache']} | memoryUsed={res['memoria_cache_bytes']} B"
        )
        if manter:
            ui_url, _ = ui_url_e_app_id(spark)
            if args.esperar_segundos > 0:
                print(
                    f"\nStorage ativo em {ui_url}/storage/ (aguardando {args.esperar_segundos:.0f} s)...",
                    flush=True,
                )
                time.sleep(args.esperar_segundos)
            else:
                print(f"\nStorage ativo em {ui_url}/storage/. Pressione Enter para encerrar...", flush=True)
                input()
            spark.catalog.clearCache()
            apos = sum(int(r.get("memoryUsed", 0) or 0) for r in listar_storage(spark))
            print(f"  Apos clearCache/unpersist -> memoryUsed={apos} B")
        else:
            print(f"  Apos unpersist -> memoryUsed={res['memoria_apos_unpersist_bytes']} B")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
