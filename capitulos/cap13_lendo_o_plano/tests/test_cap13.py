"""Testes automatizados para exemplos e exercicios do Capitulo 13."""

from __future__ import annotations

import os
from pathlib import Path
import sys

import pytest
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap13_lendo_o_plano.exemplos import (
    ex01_quatro_planos_e_catalyst,
    ex02_pushdown_parquet_e_armadilhas,
    ex03_aqe_em_tempo_real,
    ex04_spark_ui_sql_e_stages,
    ex05_quebre_e_desconfie_da_ia,
)

PULAR_PARQUET_WINDOWS = pytest.mark.skipif(
    sys.platform == "win32" and not os.environ.get("HADOOP_HOME"),
    reason=(
        "Gravacao/leitura de diretorio Parquet no Windows exige o Docker do livro: "
        'docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed '
        "uv run --no-sync pytest capitulos/cap13_lendo_o_plano/tests -v"
    ),
)


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap13_lendo_o_plano",
        "exercicios_cap13",
        "solucoes_cap13",
        usando_gabarito,
    )


def _gerar_csv_cap13(destino: Path) -> Path:
    linhas = [
        "TP_FUNDO_CLASSE;CNPJ_FUNDO_CLASSE;ID_SUBCLASSE;DT_COMPTC;VL_TOTAL;VL_QUOTA;VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST"
    ]
    for i in range(400):
        cnpj = f"{i % 40:02d}.000.000/0001-{(i % 40):02d}"
        data = f"2026-11-{(i // 100) + 3:02d}"
        pl = 6_000_000_000.0 if i % 20 == 0 else 1_200_000_000.0 if i % 5 == 0 else 50_000_000.0
        linhas.append(f"CLASSES - FIF;{cnpj};;{data};{pl};12.34;{pl};100.0;20.0;25")
    destino.write_text("\n".join(linhas) + "\n", encoding="utf-8")
    return destino


def test_cap13_exemplos_em_memoria(spark, tmp_path: Path) -> None:
    """Valida ex01, ex03, ex04 e ex05 em memoria (Windows nativo e Docker)."""
    csv_sint = _gerar_csv_cap13(tmp_path / "cvm_c13.csv")

    r1 = ex01_quatro_planos_e_catalyst.analisar_quatro_planos(spark, caminho_csv=csv_sint)
    assert r1["total_filtrado"] > 0
    assert "== Parsed Logical Plan ==" in r1["plano_estendido"]
    assert "== Optimized Logical Plan ==" in r1["plano_estendido"]
    assert "taxa_cota_total" not in r1["plano_formatado"]

    r3 = ex03_aqe_em_tempo_real.demonstrar_aqe_em_tempo_real(spark, caminho_csv=csv_sint)
    assert r3["particoes_aqe_off"] == 200
    assert r3["particoes_aqe_on"] < 200
    assert "AQEShuffleRead coalesced" in r3["plano_depois_coalesce"]
    assert "SortMergeJoin" in r3["plano_join_antes"]
    assert "BroadcastHashJoin" in r3["plano_join_depois"]

    r4 = ex04_spark_ui_sql_e_stages.coletar_metricas_spark_ui(spark, caminho_csv=csv_sint)
    assert r4["ui_url"] != ""
    assert len(r4["stages"]) >= 2
    assert len(r4["sqls"]) >= 2

    r5 = ex05_quebre_e_desconfie_da_ia.executar_quebras_e_ia(
        spark, caminho_csv=csv_sint, rodadas=2
    )
    assert r5["antes_tem_is_final_false"] is True
    assert r5["depois_tem_is_final_true"] is True
    assert r5["particoes_ia"] == 200
    assert r5["particoes_repart_aqe_on"] == 200
    assert r5["particoes_auditada"] < 200
    assert r5["exchanges_ia"] == 1
    assert r5["exchanges_repart_aqe_on"] == 1
    assert r5["exchanges_auditada"] == 1
    assert "REPARTITION_BY_NUM" in r5["plano_ia_exec"]
    assert "partial_count" not in r5["plano_ia_exec"]
    assert "partial_count" in r5["plano_aud_exec"]
    assert "AQEShuffleRead coalesced" in r5["plano_aud_exec"]
    assert r5["totais_identicos"] is True


@PULAR_PARQUET_WINDOWS
def test_cap13_ex02_parquet_pushdown(spark, tmp_path: Path) -> None:
    """Valida PartitionFilters e PushedFilters em Parquet no Docker."""
    csv_sint = _gerar_csv_cap13(tmp_path / "cvm_c13_disk.csv")
    r2 = ex02_pushdown_parquet_e_armadilhas.comparar_pushdown_parquet(
        spark, caminho_csv=csv_sint, pasta_base=tmp_path / "parquet_c13"
    )
    assert r2["limpo_igual_push"] is True
    assert "PartitionFilters: [isnotnull(DT_COMPTC" in r2["scan_limpo"]
    assert "GreaterThanOrEqual(VL_PATRIM_LIQ,1.0E9)" in r2["scan_limpo"]
    assert "PartitionFilters: []" in r2["scan_quebra_part"]
    assert "GreaterThanOrEqual" not in r2["scan_quebra_push"]


def test_verde_inspecionar_otimizacoes_catalyst(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df = spark.createDataFrame(
        [("00.000.000/0001-01", 2_000_000_000.0), ("00.000.000/0001-02", 500_000.0)],
        ["CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ"],
    )
    res = chamar_exercicio(
        mod.inspecionar_otimizacoes_catalyst,
        "🟢 Aquecimento",
        arq,
        df,
    )
    assert res["contem_parsed"] is True
    assert res["contem_optimized"] is True
    assert res["contem_physical"] is True
    assert res["dobrou_constante"] is True
    assert "== Physical Plan ==" in res["plano_formatted"]


def test_amarelo_comparar_planos_filtro_limpo_vs_funcao(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df = spark.createDataFrame(
        [("00.000.000/0001-01", 2_000_000_000.0), ("00.000.000/0001-02", 500_000_000.0)],
        ["CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ"],
    )
    res = chamar_exercicio(
        mod.comparar_planos_filtro_limpo_vs_funcao,
        "🟡 Aplicação",
        arq,
        df,
        1_000_000_000.0,
    )
    assertDataFrameEqual(res["df_limpo"], res["df_funcao"])
    assert "Filter" in res["plano_limpo"]
    assert "+ 0.0" in res["plano_funcao"]


def test_vermelho_medir_coalescencia_aqe(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df = spark.range(0, 200).selectExpr("CAST(id % 4 AS STRING) AS DT_COMPTC", "id AS val")
    res = chamar_exercicio(
        mod.medir_coalescencia_aqe,
        "🔴 Desafio",
        arq,
        spark,
        df,
    )
    assert res["particoes_aqe_off"] == 100
    assert res["particoes_aqe_on"] < 100
    assert res["reduziu_particoes"] is True
    assert res["linhas_iguais"] is True
