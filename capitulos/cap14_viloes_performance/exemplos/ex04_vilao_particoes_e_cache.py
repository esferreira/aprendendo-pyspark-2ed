"""Exemplo 4 do Cap. 14: Viloes 4 e 5 — Particoes (aquecimento + alternancia) e ciclo real de Cache."""

from __future__ import annotations

import argparse
from pathlib import Path
import statistics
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
    rodadas_parts: int = 3,
    manter_cache_final: bool = False,
) -> dict[str, object]:
    """Mede particoes (1/4/200) sobre CNPJ_FUNDO_CLASSE com alternancia e audita StorageLevel/cache."""
    orig_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    orig_parts = spark.conf.get("spark.sql.shuffle.partitions", "200")
    df_base = None
    df_reuso = None
    try:
        # Parte A — Numero de particoes (1 vs 4 vs 200) agrupando por ~25 mil CNPJs (carga pesada no shuffle)
        df_base = (
            carregar_cvm_cap14(spark, caminho_csv)
            .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST")
            .cache()
        )
        linhas_cvm = df_base.count()

        # Aquecimento antes de cronometrar
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.shuffle.partitions", "4")
        df_base.groupBy("CNPJ_FUNDO_CLASSE").agg(F.sum("VL_PATRIM_LIQ")).collect()

        tempos_parts: dict[int, list[float]] = {1: [], 4: [], 200: []}
        tasks_parts: dict[int, int] = {}
        exec_ms_parts: dict[int, int] = {}
        ordens_parts = [(1, 4, 200), (200, 4, 1), (4, 1, 200)]

        for idx in range(rodadas_parts):
            for n_parts in ordens_parts[idx % len(ordens_parts)]:
                spark.conf.set("spark.sql.shuffle.partitions", str(n_parts))
                tag = f"Cap14 Ex04 - Particoes={n_parts} [{'ref' if idx == 0 else f'r{idx+1}'}]"
                spark.sparkContext.setJobDescription(tag)
                t0 = time.perf_counter()
                df_base.groupBy("CNPJ_FUNDO_CLASSE").agg(F.sum("VL_PATRIM_LIQ")).collect()
                tempos_parts[n_parts].append(round(time.perf_counter() - t0, 3))
                if idx == 0:
                    stgs = stages_por_descricao(spark, tag)
                    consumidores = [s for s in stgs if int(s.get("shuffleReadBytes", 0) or 0) > 0]
                    alvo = max(consumidores or stgs, key=lambda s: int(s.get("shuffleReadBytes", 0) or 0))
                    tasks_parts[n_parts] = int(alvo.get("numTasks", 0) or 0)
                    exec_ms_parts[n_parts] = int(alvo.get("executorRunTime", 0) or 0)

        resultados_parts: dict[int, dict[str, object]] = {
            n: {
                "tempo_s": round(statistics.median(tempos_parts[n]), 3),
                "tempos": tempos_parts[n],
                "num_tasks_consumidor": tasks_parts.get(n, n),
                "executor_run_time_ms": exec_ms_parts.get(n, 0),
            }
            for n in (1, 4, 200)
        }

        df_base.unpersist(blocking=True)
        df_base = None

        # Parte B — StorageLevel (.cache() vs persist(MEMORY_AND_DISK)) + 1 uso vs 4 usos com aquecimento e alternancia
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.shuffle.partitions", "8")

        # Comparacao explicita dos dois niveis de armazenamento em PySpark e natureza lazy de .cache()
        df_nivel_cache = carregar_cvm_cap14(spark, caminho_csv).select(
            "CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST"
        ).cache()
        storage_level_cache = str(df_nivel_cache.storageLevel)
        rdds_storage_antes_acao = len(listar_storage(spark))
        df_nivel_cache.unpersist(blocking=True)

        # Aquecimento de leitura CSV e parser JVM fora da cronometragem
        carregar_cvm_cap14(spark, caminho_csv).select(
            "CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST"
        ).filter(F.col("VL_PATRIM_LIQ") >= 1e9).count()

        # 1 uso apenas: alternando ordem sem_cache vs com_cache (limpando imediatamente apos cada rodada)
        tempos_1_sem: list[float] = []
        tempos_1_com: list[float] = []
        for idx in range(3):
            par = ("sem", "com") if idx % 2 == 0 else ("com", "sem")
            for modo in par:
                if modo == "sem":
                    df_s = carregar_cvm_cap14(spark, caminho_csv).select(
                        "CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST"
                    )
                    t0 = time.perf_counter()
                    df_s.filter(F.col("VL_PATRIM_LIQ") >= 1e9).count()
                    tempos_1_sem.append(round(time.perf_counter() - t0, 3))
                else:
                    df_c = carregar_cvm_cap14(spark, caminho_csv).select(
                        "CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST"
                    ).cache()
                    t0 = time.perf_counter()
                    df_c.filter(F.col("VL_PATRIM_LIQ") >= 1e9).count()
                    tempos_1_com.append(round(time.perf_counter() - t0, 3))
                    df_c.unpersist(blocking=True)

        # 4 usos reais: alternando ordem (sem_cache vs persist(StorageLevel.MEMORY_AND_DISK))
        tempos_4_sem: list[float] = []
        tempos_4_com: list[float] = []
        storage_level_persist = ""
        rdds_ativo = 0
        particoes_cache = 0
        mem_usada_ativo = 0

        for idx in range(2):
            par4 = ("sem", "com") if idx == 0 else ("com", "sem")
            for modo in par4:
                if modo == "sem":
                    df_sem = carregar_cvm_cap14(spark, caminho_csv).select(
                        "CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST"
                    )
                    t0 = time.perf_counter()
                    _ = df_sem.count()
                    _ = df_sem.agg(F.sum("VL_PATRIM_LIQ")).collect()
                    _ = df_sem.groupBy("DT_COMPTC").count().collect()
                    _ = df_sem.filter(F.col("NR_COTST") >= 100).count()
                    tempos_4_sem.append(round(time.perf_counter() - t0, 3))
                else:
                    df_reuso = (
                        carregar_cvm_cap14(spark, caminho_csv)
                        .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST")
                        .persist(StorageLevel.MEMORY_AND_DISK)
                    )
                    storage_level_persist = str(df_reuso.storageLevel)
                    t0 = time.perf_counter()
                    _ = df_reuso.count()
                    _ = df_reuso.agg(F.sum("VL_PATRIM_LIQ")).collect()
                    _ = df_reuso.groupBy("DT_COMPTC").count().collect()
                    _ = df_reuso.filter(F.col("NR_COTST") >= 100).count()
                    tempos_4_com.append(round(time.perf_counter() - t0, 3))
                    st_ativo = listar_storage(spark)
                    rdds_ativo = len(st_ativo)
                    particoes_cache = sum(int(r.get("numCachedPartitions", 0) or 0) for r in st_ativo)
                    mem_usada_ativo = sum(int(r.get("memoryUsed", 0) or 0) for r in st_ativo)
                    if not (manter_cache_final and idx == 1):
                        df_reuso.unpersist(blocking=True)
                        df_reuso = None

        if not manter_cache_final:
            mem_apos_unpersist = sum(int(r.get("memoryUsed", 0) or 0) for r in listar_storage(spark))
        else:
            mem_apos_unpersist = -1

        return {
            "linhas_cvm": int(linhas_cvm),
            "particoes": resultados_parts,
            "rdds_storage_antes_acao": rdds_storage_antes_acao,
            "storage_level_cache": storage_level_cache,
            "storage_level_persist": storage_level_persist,
            "tempos_1_uso_sem_cache": tempos_1_sem,
            "tempos_1_uso_com_cache": tempos_1_com,
            "tempo_1_uso_sem_cache_s": round(statistics.median(tempos_1_sem), 3),
            "tempo_1_uso_com_cache_s": round(statistics.median(tempos_1_com), 3),
            "tempos_4_usos_sem_cache": tempos_4_sem,
            "tempos_4_usos_com_cache": tempos_4_com,
            "tempo_4_usos_sem_cache_s": round(statistics.median(tempos_4_sem), 3),
            "tempo_4_usos_com_cache_s": round(statistics.median(tempos_4_com), 3),
            "rdds_storage_ativo": rdds_ativo,
            "particoes_em_cache": int(particoes_cache),
            "memoria_cache_bytes": int(mem_usada_ativo),
            "memoria_apos_unpersist_bytes": int(mem_apos_unpersist),
        }
    finally:
        spark.sparkContext.setJobDescription("")
        if df_base is not None:
            df_base.unpersist(blocking=True)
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
        print(f"Base CVM: {res['linhas_cvm']} linhas (master=local[2], agrupamento por CNPJ_FUNDO_CLASSE)")
        print("Parte A — Efeito de spark.sql.shuffle.partitions (AQE OFF, medianas com alternancia):")
        for n_parts, info in res["particoes"].items():
            print(
                f"  particoes={n_parts:>3} -> tasks_consumidor={info['num_tasks_consumidor']:>3} | "
                f"executorRunTime={info['executor_run_time_ms']:>4} ms | mediana={info['tempo_s']:.3f} s"
            )
        print("Parte B — StorageLevel e ciclo cache()/persist()/unpersist():")
        print(f"  Storage antes da 1a acao (cache lazy)          : {res['rdds_storage_antes_acao']} RDD(s)")
        print(f"  Nivel de .cache()                              : {res['storage_level_cache']}")
        print(f"  Nivel de .persist(StorageLevel.MEMORY_AND_DISK): {res['storage_level_persist']}")
        print(
            f"  1 uso apenas (mediana 3x) -> sem cache={res['tempo_1_uso_sem_cache_s']:.3f} s vs. "
            f"com cache={res['tempo_1_uso_com_cache_s']:.3f} s"
        )
        print(
            f"  4 usos reais (mediana 2x) -> sem cache={res['tempo_4_usos_sem_cache_s']:.3f} s vs. "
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
