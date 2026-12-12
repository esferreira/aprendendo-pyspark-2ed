"""Exemplo 5 do Cap. 14: Quebre de proposito + Desconfie da IA com 4 variantes isoladas."""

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
    listar_storage,
)
from capitulos.cap14_viloes_performance.exemplos.ex02_vilao_skew_aqe_e_salting import (
    gerar_dados_enviesados,
)


def executar_quebras_e_ia(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    total_linhas_skew: int = 200_000,
    rodadas: int = 3,
) -> dict[str, object]:
    """Compara cache bruto vs. enxuto e audita 4 variantes isoladas (1 mudanca por vez)."""
    orig_bcast = spark.conf.get("spark.sql.autoBroadcastJoinThreshold", "10485760")
    orig_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    orig_skew = spark.conf.get("spark.sql.adaptive.skewJoin.enabled", "true")
    orig_parts = spark.conf.get("spark.sql.shuffle.partitions", "200")
    df_bruto = None
    df_enxuto = None
    try:
        # 1. QUEBRE DE PROPOSITO: cache bruto de 10 colunas vs. cache enxuto pos-filtro e select
        df_bruto = carregar_cvm_cap14(spark, caminho_csv).cache()
        df_bruto.count()
        mem_bruto = sum(int(r.get("memoryUsed", 0) or 0) for r in listar_storage(spark))
        df_bruto.unpersist(blocking=True)
        df_bruto = None

        df_enxuto = (
            carregar_cvm_cap14(spark, caminho_csv)
            .filter(F.col("VL_PATRIM_LIQ") >= 1e9)
            .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ")
            .cache()
        )
        linhas_enxuto = df_enxuto.count()
        mem_enxuto = sum(int(r.get("memoryUsed", 0) or 0) for r in listar_storage(spark))
        df_enxuto.unpersist(blocking=True)
        df_enxuto = None

        # 2. DESCONFIE DA IA: 4 variantes com 1 mudanca por degrau, aquecimento e ordem alternada
        df_fatos, df_chaves = gerar_dados_enviesados(spark, total_linhas=total_linhas_skew)
        df_fatos = df_fatos.cache()
        df_chaves = df_chaves.cache()
        df_fatos.count()
        df_chaves.count()

        # Aquecimento fora da cronometragem
        df_fatos.join(F.broadcast(df_chaves), on="chave", how="inner").groupBy("segmento").count().collect()

        tempos: dict[str, list[float]] = {"ia": [], "sem_cache": [], "aqe_on": [], "auditada": []}
        planos: dict[str, str] = {"ia": "", "sem_cache": "", "aqe_on": "", "auditada": ""}
        divergencias: list[str] = []

        ciclos = [
            ("ia", "sem_cache", "aqe_on", "auditada"),
            ("auditada", "aqe_on", "sem_cache", "ia"),
            ("aqe_on", "ia", "auditada", "sem_cache"),
        ]

        for idx in range(rodadas):
            ordem = ciclos[idx % len(ciclos)]
            coletas: dict[str, list[object]] = {}
            for nome in ordem:
                if nome == "ia":
                    # Receita da IA: autoBroadcast=-1 + AQE OFF + 200p + .cache() intermediario descartavel
                    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
                    spark.conf.set("spark.sql.adaptive.enabled", "false")
                    spark.conf.set("spark.sql.shuffle.partitions", "200")
                    t0 = time.perf_counter()
                    df_j_ia = df_fatos.join(df_chaves, on="chave", how="inner").cache()
                    _ = df_j_ia.count()
                    q_ia = (
                        df_j_ia.groupBy("segmento")
                        .agg(F.count("*").alias("qtd"), F.round(F.sum("valor"), 2).alias("soma"))
                        .orderBy("segmento")
                    )
                    coletas[nome] = q_ia.collect()
                    tempos[nome].append(round(time.perf_counter() - t0, 3))
                    if idx == 0:
                        planos[nome] = capturar_plano_executado(q_ia)
                    df_j_ia.unpersist(blocking=True)
                elif nome == "sem_cache":
                    # Degrau 1 isolado: remove APENAS o .cache() intermediario (mantem SMJ + AQE OFF + 200p)
                    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
                    spark.conf.set("spark.sql.adaptive.enabled", "false")
                    spark.conf.set("spark.sql.shuffle.partitions", "200")
                    q = (
                        df_fatos.join(df_chaves, on="chave", how="inner")
                        .groupBy("segmento")
                        .agg(F.count("*").alias("qtd"), F.round(F.sum("valor"), 2).alias("soma"))
                        .orderBy("segmento")
                    )
                    t0 = time.perf_counter()
                    coletas[nome] = q.collect()
                    tempos[nome].append(round(time.perf_counter() - t0, 3))
                    if idx == 0:
                        planos[nome] = capturar_plano_executado(q)
                elif nome == "aqe_on":
                    # Degrau 2 isolado: liga APENAS AQE + skewJoin (mantem autoBroadcast=-1 e 200p)
                    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
                    spark.conf.set("spark.sql.adaptive.enabled", "true")
                    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
                    spark.conf.set("spark.sql.shuffle.partitions", "200")
                    q = (
                        df_fatos.join(df_chaves, on="chave", how="inner")
                        .groupBy("segmento")
                        .agg(F.count("*").alias("qtd"), F.round(F.sum("valor"), 2).alias("soma"))
                        .orderBy("segmento")
                    )
                    t0 = time.perf_counter()
                    coletas[nome] = q.collect()
                    tempos[nome].append(round(time.perf_counter() - t0, 3))
                    if idx == 0:
                        planos[nome] = capturar_plano_executado(q)
                else:
                    # Degrau 3 isolado: troca APENAS o join para BroadcastHashJoin (mantem AQE ON)
                    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", orig_bcast)
                    spark.conf.set("spark.sql.adaptive.enabled", "true")
                    spark.conf.set("spark.sql.shuffle.partitions", "200")
                    q = (
                        df_fatos.join(F.broadcast(df_chaves), on="chave", how="inner")
                        .groupBy("segmento")
                        .agg(F.count("*").alias("qtd"), F.round(F.sum("valor"), 2).alias("soma"))
                        .orderBy("segmento")
                    )
                    t0 = time.perf_counter()
                    coletas[nome] = q.collect()
                    tempos[nome].append(round(time.perf_counter() - t0, 3))
                    if idx == 0:
                        planos[nome] = capturar_plano_executado(q)

            ref = coletas["auditada"]
            for nome in ("ia", "sem_cache", "aqe_on"):
                if len(coletas[nome]) != len(ref):
                    divergencias.append(f"rodada {idx+1}: len {nome}={len(coletas[nome])} vs aud={len(ref)}")
                else:
                    for a, b in zip(coletas[nome], ref):
                        if a["segmento"] != b["segmento"] or a["qtd"] != b["qtd"]:
                            divergencias.append(f"rodada {idx+1}: divergencia {nome} em {b['segmento']}")
                            break

        df_fatos.unpersist(blocking=True)
        df_chaves.unpersist(blocking=True)

        med_ia = round(statistics.median(tempos["ia"]), 3)
        med_sem_cache = round(statistics.median(tempos["sem_cache"]), 3)
        med_aqe = round(statistics.median(tempos["aqe_on"]), 3)
        med_aud = round(statistics.median(tempos["auditada"]), 3)
        final_aqe_on = planos["aqe_on"].split("+- == Initial Plan ==")[0]
        return {
            "memoria_cache_bruto_bytes": int(mem_bruto),
            "memoria_cache_enxuto_bytes": int(mem_enxuto),
            "linhas_enxuto": int(linhas_enxuto),
            "reducao_cache_x": round(mem_bruto / max(mem_enxuto, 1), 1),
            "exchanges_ia": contar_exchanges_final(planos["ia"]),
            "exchanges_sem_cache": contar_exchanges_final(planos["sem_cache"]),
            "exchanges_aqe_on": contar_exchanges_final(planos["aqe_on"]),
            "exchanges_auditada": contar_exchanges_final(planos["auditada"]),
            "aqe_on_tem_coalesced": "AQEShuffleRead coalesced" in final_aqe_on,
            "aqe_on_tem_skew": ("isSkew=true" in final_aqe_on) or ("skew" in final_aqe_on.lower()),
            "tempos_ia": tempos["ia"],
            "tempos_sem_cache": tempos["sem_cache"],
            "tempos_aqe_on": tempos["aqe_on"],
            "tempos_auditada": tempos["auditada"],
            "mediana_ia_s": med_ia,
            "mediana_sem_cache_s": med_sem_cache,
            "mediana_aqe_on_s": med_aqe,
            "mediana_auditada_s": med_aud,
            "fator_ia_vs_auditada": round(med_ia / med_aud, 2) if med_aud else 0.0,
            "fator_aqe_vs_auditada": round(med_aqe / med_aud, 2) if med_aud else 0.0,
            "plano_ia": planos["ia"],
            "plano_sem_cache": planos["sem_cache"],
            "plano_aqe_on": planos["aqe_on"],
            "plano_auditada": planos["auditada"],
            "totais_identicos": len(divergencias) == 0,
            "divergencias": divergencias,
        }
    finally:
        if df_bruto is not None:
            df_bruto.unpersist(blocking=True)
        if df_enxuto is not None:
            df_enxuto.unpersist(blocking=True)
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", orig_bcast)
        spark.conf.set("spark.sql.adaptive.enabled", orig_aqe)
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", orig_skew)
        spark.conf.set("spark.sql.shuffle.partitions", orig_parts)


def main() -> None:
    spark = criar_sessao("cap14_ex05_quebre_ia", master="local[2]", particoes_shuffle=16)
    try:
        res = executar_quebras_e_ia(spark, rodadas=3)
        print("1) Quebre de proposito (cache bruto 10 colunas vs. cache enxuto pos-filtro/select):")
        print(
            f"   Cache bruto (486.602 x 10 cols) : {res['memoria_cache_bruto_bytes']} B | "
            f"Cache enxuto ({res['linhas_enxuto']} x 3 cols) : {res['memoria_cache_enxuto_bytes']} B "
            f"(economia={res['reducao_cache_x']}x)"
        )
        print("2) Desconfie da IA (4 degraus isolados, aquecidos e alternados):")
        print(
            f"   1. IA (SMJ + AQE OFF + 200p + cache) : exchanges={res['exchanges_ia']} | "
            f"tempos={res['tempos_ia']} -> mediana {res['mediana_ia_s']:.3f} s"
        )
        print(
            f"   2. Sem_Cache (tira so .cache())     : exchanges={res['exchanges_sem_cache']} | "
            f"tempos={res['tempos_sem_cache']} -> mediana {res['mediana_sem_cache_s']:.3f} s"
        )
        print(
            f"   3. AQE_ON (liga so AQE + skewJoin)   : exchanges={res['exchanges_aqe_on']} | "
            f"tempos={res['tempos_aqe_on']} -> mediana {res['mediana_aqe_on_s']:.3f} s"
        )
        print(
            f"   4. Auditada (troca SMJ -> Broadcast) : exchanges={res['exchanges_auditada']} | "
            f"tempos={res['tempos_auditada']} -> mediana {res['mediana_auditada_s']:.3f} s"
        )
        print(
            f"   Fator IA vs Auditada={res['fator_ia_vs_auditada']:.2f}x | "
            f"Fator AQE_ON vs Auditada={res['fator_aqe_vs_auditada']:.2f}x | "
            f"Totais identicos={res['totais_identicos']}"
        )
        print(
            f"   AQE_ON plano: coalesced={res['aqe_on_tem_coalesced']} | isSkew={res['aqe_on_tem_skew']}"
        )
        print("\n--- Plano fisico AQE_ON (trecho) ---")
        for linha in str(res["plano_aqe_on"]).split("+- == Initial Plan ==")[0].splitlines()[:14]:
            print(f"  {linha}")
        print("\n--- Plano fisico Auditada (trecho) ---")
        for linha in str(res["plano_auditada"]).split("+- == Initial Plan ==")[0].splitlines()[:12]:
            print(f"  {linha}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
