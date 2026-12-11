"""Testes automatizados para exemplos e exercicios do Capitulo 14."""

from __future__ import annotations

from pathlib import Path

import pyspark.sql.functions as F
import pytest
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap14_viloes_performance.exemplos import (
    ex01_vilao_shuffle_e_broadcast,
    ex02_vilao_skew_aqe_e_salting,
    ex03_vilao_spill_e_memoria,
    ex04_vilao_particoes_e_cache,
    ex05_quebre_e_desconfie_da_ia,
)


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap14_viloes_performance",
        "exercicios_cap14",
        "solucoes_cap14",
        usando_gabarito,
    )


def _gerar_csv_cap14(destino: Path) -> Path:
    linhas = [
        "TP_FUNDO_CLASSE;CNPJ_FUNDO_CLASSE;ID_SUBCLASSE;DT_COMPTC;VL_TOTAL;VL_QUOTA;VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST"
    ]
    for i in range(600):
        cnpj = f"{i % 50:02d}.000.000/0001-{(i % 50):02d}"
        data = f"2026-11-{(i % 6) + 3:02d}"
        pl = 2_500_000_000.0 if i % 4 == 0 else 40_000_000.0
        cotistas = 120 if i % 3 == 0 else 5
        linhas.append(f"CLASSES - FIF;{cnpj};;{data};{pl};12.34;{pl};100.0;20.0;{cotistas}")
    destino.write_text("\n".join(linhas) + "\n", encoding="utf-8")
    return destino


def test_cap14_ex01_ex02_ex04_ex05_em_memoria(spark, tmp_path: Path) -> None:
    """Valida ex01, ex02, ex04 e ex05 em memoria (Windows nativo e Docker)."""
    csv_sint = _gerar_csv_cap14(tmp_path / "cvm_c14.csv")

    r1 = ex01_vilao_shuffle_e_broadcast.comparar_shuffle_vs_broadcast(
        spark, caminho_csv=csv_sint, rodadas=2
    )
    assert "SortMergeJoin" in str(r1["plano_smj"])
    assert "BroadcastHashJoin" in str(r1["plano_broadcast"])
    assert int(r1["shuffle_write_so_broadcast"]) < int(r1["shuffle_write_smj"])
    assert int(r1["shuffle_write_smj"]) > int(r1["shuffle_write_broadcast"])
    assert r1["totais_identicos"] is True

    r2 = ex02_vilao_skew_aqe_e_salting.demonstrar_skew_aqe_e_salting(
        spark, total_linhas=40_000, num_salts=4
    )
    assert r2["totais_join_iguais"] is True
    assert r2["totais_salt_iguais"] is True
    assert r2["stats_sem_salt"]["max_records"] > r2["stats_com_salt"]["max_records"]

    r4 = ex04_vilao_particoes_e_cache.demonstrar_particoes_e_cache(
        spark, caminho_csv=csv_sint, rodadas_parts=2
    )
    assert r4["particoes"][1]["num_tasks_consumidor"] == 1
    assert r4["particoes"][4]["num_tasks_consumidor"] == 4
    assert r4["particoes"][200]["num_tasks_consumidor"] == 200
    assert "Deserialized" in str(r4["storage_level_cache"])
    assert "Serialized" in str(r4["storage_level_persist"])
    assert r4["rdds_storage_antes_acao"] == 0
    assert r4["rdds_storage_ativo"] >= 1
    assert r4["memoria_cache_bytes"] > 0
    assert r4["memoria_apos_unpersist_bytes"] == 0

    r5 = ex05_quebre_e_desconfie_da_ia.executar_quebras_e_ia(
        spark, caminho_csv=csv_sint, total_linhas_skew=30_000, rodadas=2
    )
    assert r5["memoria_cache_bruto_bytes"] > r5["memoria_cache_enxuto_bytes"]
    assert "BroadcastHashJoin" in str(r5["plano_auditada"])
    assert int(r5["exchanges_auditada"]) < int(r5["exchanges_aqe_on"])
    assert r5["totais_identicos"] is True


def test_cap14_ex03_spill_logica(spark) -> None:
    """Valida ex03 garantindo zero spill no plano enxuto com 16 particoes."""
    r3 = ex03_vilao_spill_e_memoria.comparar_com_e_sem_spill(
        spark, total_linhas=20_000, largura_payload=120
    )
    assert r3["total_linhas"] == 20_000
    assert r3["memory_bytes_spilled_enxuto"] == 0
    assert r3["disk_bytes_spilled_enxuto"] == 0


def test_verde_evitar_shuffle_com_broadcast(spark, modulo_alvo, tmp_path: Path) -> None:
    """[VERDE] Verifica BroadcastHashJoin e totais apos filtro previo."""
    mod, arq = modulo_alvo
    csv_sint = _gerar_csv_cap14(tmp_path / "cvm_v14.csv")
    df_fatos = ex01_vilao_shuffle_e_broadcast.carregar_cvm_cap14(spark, csv_sint)
    df_dim = df_fatos.select("DT_COMPTC").distinct().withColumn("peso", F.lit(1))

    res = chamar_exercicio(
        mod.evitar_shuffle_com_broadcast,
        "🟢 Aquecimento",
        arq,
        df_fatos,
        df_dim,
        1_000_000_000.0,
    )
    assert "BroadcastHashJoin" in str(res["plano"])
    assert len(res["linhas"]) == 3
    assert sum(int(row["qtd"]) for row in res["linhas"]) == 150


def test_amarelo_join_com_salting(spark, modulo_alvo) -> None:
    """[AMARELO] Verifica igualdade exata entre join com salting e join direto."""
    mod, arq = modulo_alvo
    df_skew, df_dim = ex02_vilao_skew_aqe_e_salting.gerar_dados_enviesados(spark, total_linhas=12_000)
    esperado = (
        df_skew.join(df_dim, on="chave", how="inner")
        .groupBy("chave")
        .agg(
            F.count("*").alias("qtd"),
            F.round(F.sum("valor"), 2).alias("soma_valor"),
        )
        .orderBy("chave")
    )
    obtido = chamar_exercicio(
        mod.join_com_salting,
        "🟡 Aplicação",
        arq,
        df_skew,
        df_dim,
        "chave",
        "id",
        6,
    )
    assertDataFrameEqual(obtido, esperado)


def test_vermelho_auditar_cache_e_liberar(spark, modulo_alvo, tmp_path: Path) -> None:
    """[VERMELHO] Verifica auditagem pre-acao, em memoria e liberacao apos unpersist."""
    mod, arq = modulo_alvo
    spark.catalog.clearCache()
    csv_sint = _gerar_csv_cap14(tmp_path / "cvm_r14.csv")
    df = ex04_vilao_particoes_e_cache.carregar_cvm_cap14(spark, csv_sint).select(
        "DT_COMPTC", "VL_PATRIM_LIQ"
    )
    res = chamar_exercicio(
        mod.auditar_cache_e_liberar,
        "🔴 Desafio",
        arq,
        spark,
        df,
    )
    assert res["rdds_antes"] == 0
    assert res["total_linhas"] == 600
    assert res["rdds_ativo"] >= 1
    assert res["memoria_ativa_bytes"] > 0
    assert res["memoria_apos_unpersist_bytes"] == 0
