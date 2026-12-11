"""Exemplo 5 do Cap. 14: Quebre de proposito (cache bruto vs. enxuto) + Desconfie da IA."""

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
    rodadas: int = 5,
) -> dict[str, object]:
    """Compara cache bruto vs. cache pos-filtro/projecao e audita receita de IA contra 5 viloes."""
    orig_bcast = spark.conf.get("spark.sql.autoBroadcastJoinThreshold", "10485760")
    orig_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    orig_skew = spark.conf.get("spark.sql.adaptive.skewJoin.enabled", "true")
    orig_parts = spark.conf.get("spark.sql.shuffle.partitions", "200")
    df_bruto = None
    df_enxuto = None
    try:
        # 1. QUEBRE DE PROPOSITO: cachear tabela bruta de 10 colunas antes do filtro vs. apos filtro + select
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

        # 2. DESCONFIE DA IA: "desligue autoBroadcast e AQE, use shuffle.partitions=200 e cacheie tudo"
        df_fatos, df_chaves = gerar_dados_enviesados(spark, total_linhas=total_linhas_skew)
        df_fatos = df_fatos.cache()
        df_chaves = df_chaves.cache()
        df_fatos.count()
        df_chaves.count()

        tempos_ia: list[float] = []
        tempos_isolada_aqe: list[float] = []
        tempos_auditada: list[float] = []
        plano_ia = ""
        plano_isolada = ""
        plano_auditada = ""
        divergencias: list[str] = []

        for idx in range(rodadas):
            # Receita da IA: autoBroadcast=-1 + AQE OFF + 200 particoes + cache intermediario descartavel
            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
            spark.conf.set("spark.sql.adaptive.enabled", "false")
            spark.conf.set("spark.sql.shuffle.partitions", "200")
            t0 = time.perf_counter()
            df_j_ia = df_fatos.join(df_chaves, on="chave", how="inner").cache()
            _ = df_j_ia.count()
            r_ia = (
                df_j_ia.groupBy("segmento")
                .agg(F.count("*").alias("qtd"), F.round(F.sum("valor"), 2).alias("soma"))
                .orderBy("segmento")
                .collect()
            )
            tempos_ia.append(round(time.perf_counter() - t0, 3))
            if idx == 0:
                plano_ia = capturar_plano_executado(df_j_ia)
            df_j_ia.unpersist(blocking=True)

            # Isolada: mantem shuffle SortMergeJoin (autoBroadcast=-1), porem com AQE + skewJoin ligados e sem cache extra
            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
            spark.conf.set("spark.sql.adaptive.enabled", "true")
            spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
            spark.conf.set("spark.sql.shuffle.partitions", "200")
            q_iso = (
                df_fatos.join(df_chaves, on="chave", how="inner")
                .groupBy("segmento")
                .agg(F.count("*").alias("qtd"), F.round(F.sum("valor"), 2).alias("soma"))
                .orderBy("segmento")
            )
            t0 = time.perf_counter()
            r_iso = q_iso.collect()
            tempos_isolada_aqe.append(round(time.perf_counter() - t0, 3))
            if idx == 0:
                plano_isolada = capturar_plano_executado(q_iso)

            # Auditada: F.broadcast(df_chaves) elimina shuffle de join + AQE ON + zero cache desnecessario
            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", orig_bcast)
            spark.conf.set("spark.sql.adaptive.enabled", "true")
            spark.conf.set("spark.sql.shuffle.partitions", "16")
            q_aud = (
                df_fatos.join(F.broadcast(df_chaves), on="chave", how="inner")
                .groupBy("segmento")
                .agg(F.count("*").alias("qtd"), F.round(F.sum("valor"), 2).alias("soma"))
                .orderBy("segmento")
            )
            t0 = time.perf_counter()
            r_aud = q_aud.collect()
            tempos_auditada.append(round(time.perf_counter() - t0, 3))
            if idx == 0:
                plano_auditada = capturar_plano_executado(q_aud)

            if not (len(r_ia) == len(r_iso) == len(r_aud)):
                divergencias.append(f"rodada {idx+1}: len ia={len(r_ia)} iso={len(r_iso)} aud={len(r_aud)}")
            else:
                for row_i, row_iso, row_a in zip(r_ia, r_iso, r_aud):
                    if (
                        row_i["segmento"] != row_a["segmento"]
                        or row_iso["segmento"] != row_a["segmento"]
                        or row_i["qtd"] != row_a["qtd"]
                        or row_iso["qtd"] != row_a["qtd"]
                    ):
                        divergencias.append(f"rodada {idx+1}: divergencia em {row_a['segmento']}")
                        break

        df_fatos.unpersist(blocking=True)
        df_chaves.unpersist(blocking=True)

        med_ia = round(statistics.median(tempos_ia), 3)
        med_iso = round(statistics.median(tempos_isolada_aqe), 3)
        med_aud = round(statistics.median(tempos_auditada), 3)
        return {
            "memoria_cache_bruto_bytes": int(mem_bruto),
            "memoria_cache_enxuto_bytes": int(mem_enxuto),
            "linhas_enxuto": int(linhas_enxuto),
            "reducao_cache_x": round(mem_bruto / max(mem_enxuto, 1), 1),
            "exchanges_ia": contar_exchanges_final(plano_ia),
            "exchanges_isolada": contar_exchanges_final(plano_isolada),
            "exchanges_auditada": contar_exchanges_final(plano_auditada),
            "tempos_ia": tempos_ia,
            "tempos_isolada": tempos_isolada_aqe,
            "tempos_auditada": tempos_auditada,
            "mediana_ia_s": med_ia,
            "mediana_isolada_s": med_iso,
            "mediana_auditada_s": med_aud,
            "fator_ia_vs_auditada": round(med_ia / med_aud, 2) if med_aud else 0.0,
            "fator_isolada_vs_auditada": round(med_iso / med_aud, 2) if med_aud else 0.0,
            "plano_ia": plano_ia,
            "plano_isolada": plano_isolada,
            "plano_auditada": plano_auditada,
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
        res = executar_quebras_e_ia(spark, rodadas=5)
        print("1) Quebre de proposito (cache bruto 10 colunas vs. cache enxuto pos-filtro/select):")
        print(
            f"   Cache bruto (486.602 x 10 cols) : {res['memoria_cache_bruto_bytes']} B | "
            f"Cache enxuto ({res['linhas_enxuto']} x 3 cols) : {res['memoria_cache_enxuto_bytes']} B "
            f"(economia={res['reducao_cache_x']}x)"
        )
        print("2) Desconfie da IA (SortMergeJoin + AQE OFF + 200p + cache vs. AQE ON sem broadcast vs. BroadcastHashJoin):")
        print(
            f"   IA (SMJ + AQE OFF + cache)        -> exchanges_join={res['exchanges_ia']} | "
            f"tempos={res['tempos_ia']} -> mediana {res['mediana_ia_s']:.3f} s"
        )
        print(
            f"   Isolada (SMJ + AQE ON s/ cache)   -> exchanges={res['exchanges_isolada']} | "
            f"tempos={res['tempos_isolada']} -> mediana {res['mediana_isolada_s']:.3f} s"
        )
        print(
            f"   Auditada (Broadcast + AQE ON)     -> exchanges={res['exchanges_auditada']} | "
            f"tempos={res['tempos_auditada']} -> mediana {res['mediana_auditada_s']:.3f} s"
        )
        print(
            f"   Fator IA vs Auditada={res['fator_ia_vs_auditada']:.2f}x | "
            f"Fator Isolada vs Auditada={res['fator_isolada_vs_auditada']:.2f}x | "
            f"Totais identicos={res['totais_identicos']}"
        )
        print("\n--- Plano fisico Auditada (trecho) ---")
        for linha in str(res["plano_auditada"]).splitlines()[:10]:
            print(f"  {linha}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
