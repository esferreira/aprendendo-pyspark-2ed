"""Exemplo 1 do Cap. 14: Vilao 1 — Shuffle excessivo (SortMergeJoin vs. BroadcastHashJoin)."""

from __future__ import annotations

from pathlib import Path
import statistics
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap14_viloes_performance.exemplos._comum_cap14 import (
    capturar_plano_executado,
    carregar_cvm_cap14,
    contar_exchanges_final,
    stages_por_descricao,
)


def _somar_shuffle_stages(spark: SparkSession, prefixo_desc: str) -> tuple[int, int]:
    stages = stages_por_descricao(spark, prefixo_desc)
    write_b = sum(int(st.get("shuffleWriteBytes", 0) or 0) for st in stages)
    read_b = sum(int(st.get("shuffleReadBytes", 0) or 0) for st in stages)
    return write_b, read_b


def comparar_shuffle_vs_broadcast(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    rodadas: int = 3,
) -> dict[str, object]:
    """Compara SortMergeJoin com filtro tardio vs. filtro previo + BroadcastHashJoin."""
    orig_bcast = spark.conf.get("spark.sql.autoBroadcastJoinThreshold", "10485760")
    orig_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    orig_parts = spark.conf.get("spark.sql.shuffle.partitions", "200")
    try:
        df_cvm = carregar_cvm_cap14(spark, caminho_csv)
        df_base = df_cvm.select(
            "CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST"
        ).cache()
        linhas_base = df_base.count()

        df_dim = (
            df_base.select("DT_COMPTC")
            .distinct()
            .withColumn("peso_dia", F.when(F.dayofweek("DT_COMPTC") == 6, F.lit(1.05)).otherwise(F.lit(1.0)))
            .withColumn("etiqueta_mes", F.date_format("DT_COMPTC", "yyyy-MM"))
            .cache()
        )
        linhas_dim = df_dim.count()

        tempos_smj: list[float] = []
        tempos_bcast: list[float] = []
        plano_smj = ""
        plano_bcast = ""
        sw_smj = sr_smj = 0
        sw_bcast = sr_bcast = 0
        divergencias: list[str] = []

        for idx in range(rodadas):
            tag_smj = "Cap14 Ex01 - SortMergeJoin [ref]" if idx == 0 else f"Cap14 Ex01 - SortMergeJoin [r{idx+1}]"
            tag_bc = "Cap14 Ex01 - BroadcastHashJoin [ref]" if idx == 0 else f"Cap14 Ex01 - BroadcastHashJoin [r{idx+1}]"

            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
            spark.conf.set("spark.sql.adaptive.enabled", "false")
            spark.conf.set("spark.sql.shuffle.partitions", "16")
            spark.sparkContext.setJobDescription(tag_smj)

            q_smj = (
                df_base.join(df_dim, on="DT_COMPTC", how="inner")
                .filter((F.col("VL_PATRIM_LIQ") * F.col("peso_dia")) >= 1e9)
                .groupBy("DT_COMPTC", "etiqueta_mes")
                .agg(
                    F.count("*").alias("qtd"),
                    F.round(F.sum(F.col("VL_PATRIM_LIQ") * F.col("peso_dia")), 2).alias("soma_ponderada"),
                )
                .orderBy("DT_COMPTC")
            )
            t0 = time.perf_counter()
            res_smj = q_smj.collect()
            tempos_smj.append(round(time.perf_counter() - t0, 3))
            if idx == 0:
                plano_smj = capturar_plano_executado(q_smj)
                sw_smj, sr_smj = _somar_shuffle_stages(spark, tag_smj)

            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", orig_bcast)
            spark.conf.set("spark.sql.adaptive.enabled", "true")
            spark.conf.set("spark.sql.shuffle.partitions", "16")
            spark.sparkContext.setJobDescription(tag_bc)

            q_bc = (
                df_base.filter(F.col("VL_PATRIM_LIQ") >= (1e9 / 1.05))
                .join(F.broadcast(df_dim), on="DT_COMPTC", how="inner")
                .filter((F.col("VL_PATRIM_LIQ") * F.col("peso_dia")) >= 1e9)
                .groupBy("DT_COMPTC", "etiqueta_mes")
                .agg(
                    F.count("*").alias("qtd"),
                    F.round(F.sum(F.col("VL_PATRIM_LIQ") * F.col("peso_dia")), 2).alias("soma_ponderada"),
                )
                .orderBy("DT_COMPTC")
            )
            t0 = time.perf_counter()
            res_bc = q_bc.collect()
            tempos_bcast.append(round(time.perf_counter() - t0, 3))
            if idx == 0:
                plano_bcast = capturar_plano_executado(q_bc)
                sw_bcast, sr_bcast = _somar_shuffle_stages(spark, tag_bc)

            if len(res_smj) != len(res_bc):
                divergencias.append(f"rodada {idx+1}: len smj={len(res_smj)} bc={len(res_bc)}")
            else:
                for row_s, row_b in zip(res_smj, res_bc):
                    if row_s["DT_COMPTC"] != row_b["DT_COMPTC"] or row_s["qtd"] != row_b["qtd"]:
                        divergencias.append(f"rodada {idx+1}: divergencia em {row_s['DT_COMPTC']}")
                        break

        spark.sparkContext.setJobDescription("")
        df_base.unpersist()
        df_dim.unpersist()

        med_smj = round(statistics.median(tempos_smj), 3)
        med_bc = round(statistics.median(tempos_bcast), 3)
        return {
            "linhas_base": int(linhas_base),
            "linhas_dim": int(linhas_dim),
            "exchanges_smj": contar_exchanges_final(plano_smj),
            "exchanges_broadcast": contar_exchanges_final(plano_bcast),
            "shuffle_write_smj": int(sw_smj),
            "shuffle_read_smj": int(sr_smj),
            "shuffle_write_broadcast": int(sw_bcast),
            "shuffle_read_broadcast": int(sr_bcast),
            "reducao_shuffle_write_x": round(sw_smj / max(sw_bcast, 1), 1),
            "tempos_smj": tempos_smj,
            "tempos_broadcast": tempos_bcast,
            "mediana_smj_s": med_smj,
            "mediana_broadcast_s": med_bc,
            "ganho_x": round(med_smj / med_bc, 2) if med_bc else 0.0,
            "plano_smj": plano_smj,
            "plano_broadcast": plano_bcast,
            "totais_identicos": len(divergencias) == 0,
            "divergencias": divergencias,
        }
    finally:
        spark.sparkContext.setJobDescription("")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", orig_bcast)
        spark.conf.set("spark.sql.adaptive.enabled", orig_aqe)
        spark.conf.set("spark.sql.shuffle.partitions", orig_parts)


def main() -> None:
    spark = criar_sessao("cap14_ex01_shuffle_broadcast", master="local[2]", particoes_shuffle=16)
    try:
        res = comparar_shuffle_vs_broadcast(spark, rodadas=3)
        print(f"Base CVM: {res['linhas_base']} linhas | Dimensao datas: {res['linhas_dim']} linhas")
        print(
            f"Vilao (SortMergeJoin + filtro tardio) : mediana={res['mediana_smj_s']:.3f} s | "
            f"exchanges={res['exchanges_smj']} | shuffle_write={res['shuffle_write_smj']} B"
        )
        print(
            f"Mitigacao (Filtro previo + Broadcast)  : mediana={res['mediana_broadcast_s']:.3f} s | "
            f"exchanges={res['exchanges_broadcast']} | shuffle_write={res['shuffle_write_broadcast']} B"
        )
        print(
            f"Reducao shuffle_write={res['reducao_shuffle_write_x']}x | "
            f"Ganho tempo={res['ganho_x']}x | Totais identicos={res['totais_identicos']}"
        )
        print("\n--- Plano executado: SortMergeJoin (trecho) ---")
        for linha in str(res["plano_smj"]).splitlines()[:10]:
            print(f"  {linha}")
        print("\n--- Plano executado: BroadcastHashJoin (trecho) ---")
        for linha in str(res["plano_broadcast"]).splitlines()[:10]:
            print(f"  {linha}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
