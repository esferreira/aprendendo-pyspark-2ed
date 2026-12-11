"""Exemplo 5 do Cap. 13: Quebre de proposito (pushdown/explain antes da acao) + Desconfie da IA."""

from __future__ import annotations

import math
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
from capitulos.cap13_lendo_o_plano.exemplos._comum_cap13 import (
    capturar_plano,
    capturar_plano_executado,
    carregar_cvm_cap13,
)


def _contar_exchanges_final(plano: str) -> int:
    """Conta ocorrencias de Exchange apenas no Final Plan (evita contar Initial Plan duplicado do AQE)."""
    trecho_final = plano.split("+- == Initial Plan ==")[0]
    return trecho_final.count("Exchange")


def executar_quebras_e_ia(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    rodadas: int = 5,
) -> dict[str, object]:
    """Compara explain pre-acao vs pos-acao e audita sugestao de IA que desliga AQE e forca 200 particoes."""
    orig_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    orig_parts = spark.conf.get("spark.sql.shuffle.partitions", "200")
    try:
        df_cvm = carregar_cvm_cap13(spark, caminho_csv)
        df_base = df_cvm.select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ").cache()
        linhas_base = df_base.count()

        # 1. QUEBRE DE PROPOSITO: explain antes da acao nao mostra plano final do AQE
        spark.conf.set("spark.sql.shuffle.partitions", "200")
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        df_agg = df_base.groupBy("DT_COMPTC").agg(F.sum("VL_PATRIM_LIQ").alias("soma"))
        plano_antes = capturar_plano(df_agg, mode="simple")
        df_agg.collect()
        plano_depois = capturar_plano_executado(df_agg)

        # 2. DESCONFIE DA IA: "desligue o AQE + shuffle.partitions=200 + repartition(200) antes de groupBy"
        # Medimos tambem o efeito isolado de repartition(200) com AQE ON para separar as duas armadilhas.
        tempos_ia: list[float] = []
        tempos_repart_aqe: list[float] = []
        tempos_aud: list[float] = []
        divergencias: list[str] = []

        q_ia = df_base.repartition(200, "DT_COMPTC").groupBy("DT_COMPTC").agg(
            F.count("*").alias("qtd"), F.round(F.sum("VL_PATRIM_LIQ"), 2).alias("soma")
        )
        q_repart_aqe = df_base.repartition(200, "DT_COMPTC").groupBy("DT_COMPTC").agg(
            F.count("*").alias("qtd"), F.round(F.sum("VL_PATRIM_LIQ"), 2).alias("soma")
        )
        q_aud = df_base.groupBy("DT_COMPTC").agg(
            F.count("*").alias("qtd"), F.round(F.sum("VL_PATRIM_LIQ"), 2).alias("soma")
        )

        plano_ia_exec = ""
        plano_repart_aqe_exec = ""
        plano_aud_exec = ""
        parts_ia = 0
        parts_repart_aqe = 0
        parts_aud = 0

        for idx in range(rodadas):
            spark.conf.set("spark.sql.shuffle.partitions", "200")
            spark.conf.set("spark.sql.adaptive.enabled", "false")
            t0 = time.perf_counter()
            r_ia = q_ia.orderBy("DT_COMPTC").collect()
            tempos_ia.append(round(time.perf_counter() - t0, 3))
            if idx == 0:
                parts_ia = q_ia.rdd.getNumPartitions()
                plano_ia_exec = capturar_plano_executado(q_ia)

            spark.conf.set("spark.sql.shuffle.partitions", "200")
            spark.conf.set("spark.sql.adaptive.enabled", "true")
            t0 = time.perf_counter()
            r_rep = q_repart_aqe.orderBy("DT_COMPTC").collect()
            tempos_repart_aqe.append(round(time.perf_counter() - t0, 3))
            if idx == 0:
                parts_repart_aqe = q_repart_aqe.rdd.getNumPartitions()
                plano_repart_aqe_exec = capturar_plano_executado(q_repart_aqe)

            spark.conf.set("spark.sql.shuffle.partitions", "200")
            spark.conf.set("spark.sql.adaptive.enabled", "true")
            t0 = time.perf_counter()
            r_aud = q_aud.orderBy("DT_COMPTC").collect()
            tempos_aud.append(round(time.perf_counter() - t0, 3))
            if idx == 0:
                parts_aud = q_aud.rdd.getNumPartitions()
                plano_aud_exec = capturar_plano_executado(q_aud)

            if len(r_ia) != len(r_aud) or len(r_rep) != len(r_aud):
                divergencias.append(f"rodada {idx+1}: len ia={len(r_ia)} rep={len(r_rep)} aud={len(r_aud)}")
            else:
                for row_i, row_r, row_a in zip(r_ia, r_rep, r_aud):
                    if (
                        row_i["DT_COMPTC"] != row_a["DT_COMPTC"]
                        or row_r["DT_COMPTC"] != row_a["DT_COMPTC"]
                        or row_i["qtd"] != row_a["qtd"]
                        or row_r["qtd"] != row_a["qtd"]
                        or not math.isclose(
                            float(row_i["soma"] or 0.0), float(row_a["soma"] or 0.0), rel_tol=1e-9, abs_tol=1e-2
                        )
                        or not math.isclose(
                            float(row_r["soma"] or 0.0), float(row_a["soma"] or 0.0), rel_tol=1e-9, abs_tol=1e-2
                        )
                    ):
                        divergencias.append(f"rodada {idx+1}: divergencia em {row_a['DT_COMPTC']}")
                        break

        med_ia = round(statistics.median(tempos_ia), 3)
        med_repart_aqe = round(statistics.median(tempos_repart_aqe), 3)
        med_aud = round(statistics.median(tempos_aud), 3)
        df_base.unpersist()
        return {
            "linhas_base": int(linhas_base),
            "antes_tem_is_final_false": "isFinalPlan=false" in plano_antes,
            "depois_tem_is_final_true": "isFinalPlan=true" in plano_depois,
            "depois_tem_coalesced": "AQEShuffleRead coalesced" in plano_depois,
            "particoes_ia": int(parts_ia),
            "particoes_repart_aqe_on": int(parts_repart_aqe),
            "particoes_auditada": int(parts_aud),
            "exchanges_ia": _contar_exchanges_final(plano_ia_exec),
            "exchanges_repart_aqe_on": _contar_exchanges_final(plano_repart_aqe_exec),
            "exchanges_auditada": _contar_exchanges_final(plano_aud_exec),
            "tempos_ia": tempos_ia,
            "tempos_repart_aqe_on": tempos_repart_aqe,
            "tempos_auditada": tempos_aud,
            "mediana_ia_s": med_ia,
            "mediana_repart_aqe_on_s": med_repart_aqe,
            "mediana_auditada_s": med_aud,
            "fator": round(med_ia / med_aud, 2) if med_aud else 0.0,
            "fator_repart_isolado": round(med_repart_aqe / med_aud, 2) if med_aud else 0.0,
            "plano_ia_exec": plano_ia_exec,
            "plano_repart_aqe_on_exec": plano_repart_aqe_exec,
            "plano_aud_exec": plano_aud_exec,
            "totais_identicos": len(divergencias) == 0,
            "divergencias": divergencias,
        }
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", orig_aqe)
        spark.conf.set("spark.sql.shuffle.partitions", orig_parts)


def main() -> None:
    spark = criar_sessao("cap13_ex05_quebre_ia", master="local[2]", particoes_shuffle=4)
    try:
        res = executar_quebras_e_ia(spark, rodadas=5)
        print(f"Base CVM em memoria: {res['linhas_base']} linhas")
        print(
            "1) explain() ANTES vs DEPOIS da acao: "
            f"antes(isFinalPlan=false)={res['antes_tem_is_final_false']} | "
            f"depois(isFinalPlan=true)={res['depois_tem_is_final_true']} | "
            f"AQEShuffleRead coalesced={res['depois_tem_coalesced']}"
        )
        print("2) Desconfie da IA (AQE OFF + repartition(200) vs. repartition(200) com AQE ON vs. AQE ON sem repartition):")
        print(
            f"   IA (AQE OFF + repartition 200)      -> particoes={res['particoes_ia']} | exchanges={res['exchanges_ia']} | "
            f"tempos={res['tempos_ia']} -> mediana {res['mediana_ia_s']:.3f} s"
        )
        print(
            f"   Isolada (AQE ON + repartition 200)  -> particoes={res['particoes_repart_aqe_on']} | exchanges={res['exchanges_repart_aqe_on']} | "
            f"tempos={res['tempos_repart_aqe_on']} -> mediana {res['mediana_repart_aqe_on_s']:.3f} s"
        )
        print(
            f"   Auditada (AQE ON sem repartition)   -> particoes={res['particoes_auditada']} | exchanges={res['exchanges_auditada']} | "
            f"tempos={res['tempos_auditada']} -> mediana {res['mediana_auditada_s']:.3f} s"
        )
        print(
            f"   Fator IA vs Auditada={res['fator']:.2f}x | Fator repartition isolado={res['fator_repart_isolado']:.2f}x | "
            f"Totais identicos={res['totais_identicos']} | divergencias={res['divergencias']}"
        )
        print("\n--- Plano fisico IA (AQE OFF + repartition(200)) ---")
        print(res["plano_ia_exec"].strip())
        print("\n--- Plano fisico Auditada (AQE ON sem repartition) ---")
        print(res["plano_aud_exec"].strip())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
