"""Exemplo 1 do Cap. 14: Vilao 1 — Shuffle excessivo (variantes isoladas com aquecimento e alternancia)."""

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
    """Compara SortMergeJoin (vilao), apenas Broadcast (isolada) e Pre-filtro + Broadcast + AQE."""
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

        # Aquecimento antes de cronometrar
        df_base.filter(F.col("VL_PATRIM_LIQ") >= 1e9).join(F.broadcast(df_dim), "DT_COMPTC").count()

        tempos: dict[str, list[float]] = {"vilao": [], "so_bcast": [], "completo": []}
        planos: dict[str, str] = {"vilao": "", "so_bcast": "", "completo": ""}
        shuffle_stats: dict[str, tuple[int, int]] = {"vilao": (0, 0), "so_bcast": (0, 0), "completo": (0, 0)}
        divergencias: list[str] = []

        ciclos = [
            ("vilao", "so_bcast", "completo"),
            ("completo", "so_bcast", "vilao"),
            ("so_bcast", "completo", "vilao"),
        ]

        for idx in range(rodadas):
            ordem = ciclos[idx % len(ciclos)]
            coletas: dict[str, list[object]] = {}
            for nome in ordem:
                tag = f"Cap14 Ex01 - {nome} [{'ref' if idx == 0 else f'r{idx+1}'}]"
                if nome == "vilao":
                    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
                    spark.conf.set("spark.sql.adaptive.enabled", "false")
                    spark.conf.set("spark.sql.shuffle.partitions", "16")
                    df_j = df_base.join(df_dim, on="DT_COMPTC", how="inner").filter(
                        (F.col("VL_PATRIM_LIQ") * F.col("peso_dia")) >= 1e9
                    )
                elif nome == "so_bcast":
                    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", orig_bcast)
                    spark.conf.set("spark.sql.adaptive.enabled", "false")
                    spark.conf.set("spark.sql.shuffle.partitions", "16")
                    df_j = df_base.join(F.broadcast(df_dim), on="DT_COMPTC", how="inner").filter(
                        (F.col("VL_PATRIM_LIQ") * F.col("peso_dia")) >= 1e9
                    )
                else:
                    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", orig_bcast)
                    spark.conf.set("spark.sql.adaptive.enabled", "true")
                    spark.conf.set("spark.sql.shuffle.partitions", "16")
                    df_j = (
                        df_base.filter(F.col("VL_PATRIM_LIQ") >= (1e9 / 1.05))
                        .join(F.broadcast(df_dim), on="DT_COMPTC", how="inner")
                        .filter((F.col("VL_PATRIM_LIQ") * F.col("peso_dia")) >= 1e9)
                    )

                q = (
                    df_j.groupBy("DT_COMPTC", "etiqueta_mes")
                    .agg(
                        F.count("*").alias("qtd"),
                        F.round(F.sum(F.col("VL_PATRIM_LIQ") * F.col("peso_dia")), 2).alias("soma_ponderada"),
                    )
                    .orderBy("DT_COMPTC")
                )
                spark.sparkContext.setJobDescription(tag)
                t0 = time.perf_counter()
                coletas[nome] = q.collect()
                tempos[nome].append(round(time.perf_counter() - t0, 3))
                if idx == 0:
                    planos[nome] = capturar_plano_executado(q)
                    shuffle_stats[nome] = _somar_shuffle_stages(spark, tag)

            ref = coletas["completo"]
            for nome in ("vilao", "so_bcast"):
                if len(coletas[nome]) != len(ref):
                    divergencias.append(f"rodada {idx+1}: len {nome}={len(coletas[nome])} vs completo={len(ref)}")
                else:
                    for a, b in zip(coletas[nome], ref):
                        if a["DT_COMPTC"] != b["DT_COMPTC"] or a["qtd"] != b["qtd"]:
                            divergencias.append(f"rodada {idx+1}: divergencia em {nome} {a['DT_COMPTC']}")
                            break

        spark.sparkContext.setJobDescription("")
        df_base.unpersist()
        df_dim.unpersist()

        med_vilao = round(statistics.median(tempos["vilao"]), 3)
        med_so_bc = round(statistics.median(tempos["so_bcast"]), 3)
        med_comp = round(statistics.median(tempos["completo"]), 3)
        sw_smj, sr_smj = shuffle_stats["vilao"]
        sw_so_bc, sr_so_bc = shuffle_stats["so_bcast"]
        sw_comp, sr_comp = shuffle_stats["completo"]

        return {
            "linhas_base": int(linhas_base),
            "linhas_dim": int(linhas_dim),
            "exchanges_smj": contar_exchanges_final(planos["vilao"]),
            "exchanges_so_broadcast": contar_exchanges_final(planos["so_bcast"]),
            "exchanges_broadcast": contar_exchanges_final(planos["completo"]),
            "shuffle_write_smj": int(sw_smj),
            "shuffle_read_smj": int(sr_smj),
            "shuffle_write_so_broadcast": int(sw_so_bc),
            "shuffle_read_so_broadcast": int(sr_so_bc),
            "shuffle_write_broadcast": int(sw_comp),
            "shuffle_read_broadcast": int(sr_comp),
            "reducao_so_broadcast_x": round(sw_smj / max(sw_so_bc, 1), 1),
            "reducao_shuffle_write_x": round(sw_smj / max(sw_comp, 1), 1),
            "tempos_smj": tempos["vilao"],
            "tempos_so_broadcast": tempos["so_bcast"],
            "tempos_broadcast": tempos["completo"],
            "mediana_smj_s": med_vilao,
            "mediana_so_broadcast_s": med_so_bc,
            "mediana_broadcast_s": med_comp,
            "ganho_x": round(med_vilao / med_comp, 2) if med_comp else 0.0,
            "plano_smj": planos["vilao"],
            "plano_so_broadcast": planos["so_bcast"],
            "plano_broadcast": planos["completo"],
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
            f"1) Vilao (SMJ + filtro tardio)       : mediana={res['mediana_smj_s']:.3f} s | "
            f"exchanges={res['exchanges_smj']} | shuffle_write={res['shuffle_write_smj']} B"
        )
        print(
            f"2) Isolada (So Broadcast, AQE OFF)   : mediana={res['mediana_so_broadcast_s']:.3f} s | "
            f"exchanges={res['exchanges_so_broadcast']} | shuffle_write={res['shuffle_write_so_broadcast']} B"
        )
        print(
            f"3) Completa (Pre-filtro + Broadcast) : mediana={res['mediana_broadcast_s']:.3f} s | "
            f"exchanges={res['exchanges_broadcast']} | shuffle_write={res['shuffle_write_broadcast']} B"
        )
        print(
            f"Reducao shuffle_write (so Broadcast)={res['reducao_so_broadcast_x']}x | "
            f"(Completa)={res['reducao_shuffle_write_x']}x | Ganho tempo={res['ganho_x']}x | "
            f"Totais identicos={res['totais_identicos']}"
        )
        print("\n--- Plano executado: SortMergeJoin (trecho) ---")
        for linha in str(res["plano_smj"]).splitlines()[:10]:
            print(f"  {linha}")
        print("\n--- Plano executado: Completa BroadcastHashJoin (trecho) ---")
        for linha in str(res["plano_broadcast"]).splitlines()[:10]:
            print(f"  {linha}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
