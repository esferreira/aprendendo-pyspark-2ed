"""Testes automatizados para exemplos e exercicios do Capitulo 19."""

from __future__ import annotations

import io
import json
import logging
import os
from pathlib import Path
import sys

from pyspark.sql.types import DecimalType
import pytest

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap19_projeto_medalhao.exemplos import (
    ex01_ingestao_bronze,
    ex02_refino_prata_e_quarentena,
    ex03_camada_ouro_e_reconciliacao,
    ex04_benchmark_ouro_e_rastreabilidade,
    ex05_quebre_e_desconfie_da_ia,
)
from capitulos.cap19_projeto_medalhao.exemplos._medalhao_core import (
    ConfigMedalhao,
    SCHEMA_OURO,
    SCHEMA_PRATA,
    gerar_dimensao_clientes,
    gerar_lote_bruto_sujo,
    ingerir_bronze,
)


SEM_HADOOP_WINDOWS = sys.platform.startswith("win") and not (
    os.environ.get("HADOOP_HOME") or os.environ.get("hadoop.home.dir")
)


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap19_projeto_medalhao",
        "exercicios_cap19",
        "solucoes_cap19",
        usando_gabarito,
    )


def test_cap19_ex01_ex02_ex03_ex05_em_memoria(spark) -> None:
    """Valida Bronze (ex01), Prata/Quarentena (ex02), Ouro/reconciliacao (ex03) e quebras (ex05)."""
    r1 = ex01_ingestao_bronze.executar_ingestao_bronze(spark, n_base=2_000)
    assert r1["n_bronze"] == 2_100
    assert r1["duplicatas_esperadas"] == 100

    r2 = ex02_refino_prata_e_quarentena.executar_prata_e_quarentena(spark, n_base=2_000)
    assert r2["schema_prata_valido"] is True
    assert r2["n_duplicatas_removidas"] == 100
    assert r2["n_prata"] + r2["n_quarentena"] == r2["n_dedup"]
    assert r2["motivos_quarentena"] == {"CLIENTE_INEXISTENTE": 40, "QTD_INVALIDA": 40, "VALOR_INVALIDO": 40}

    r3 = ex03_camada_ouro_e_reconciliacao.executar_ouro_e_reconciliacao(spark, n_base=2_000)
    rec = r3["reconciliacao"]
    assert rec["fechamento_ok"] is True
    assert rec["qualidade_aprovada"] is True
    assert "Publicacao da Ouro bloqueada" in str(r3["erro_bloqueio_48"])

    assert isinstance(SCHEMA_PRATA["valor_total"].dataType, DecimalType)
    assert isinstance(SCHEMA_OURO["receita_bruta"].dataType, DecimalType)

    r5 = ex05_quebre_e_desconfie_da_ia.executar_quebras_e_ia(spark)
    assert "CAST_INVALID_INPUT" in str(r5["erro_ansi_cast"])
    assert r5["n_apos_inner"] == 2
    assert "AssertionError" in str(r5["erro_reconciliacao_inner"])
    assert r5["receita_ped01_sem_dedup"] == 350.0
    assert r5["valor_ia_dropdup"] == 100.0
    assert r5["valor_auditado"] == 250.0


@pytest.mark.skipif(SEM_HADOOP_WINDOWS, reason="Exige HADOOP_HOME (winutils) no Windows; validado no Docker")
def test_cap19_ex04_disco_parquet_e_partition_filters(spark, tmp_path: Path) -> None:
    """Valida persistencia Parquet em todas as camadas e poda PartitionFilters na Ouro."""
    r4 = ex04_benchmark_ouro_e_rastreabilidade.executar_benchmark_ouro_em_disco(
        spark, tmp_path / "medalhao", n_base=4_000
    )
    assert r4["resultados_identicos"] is True
    assert r4["tem_partition_filters"] is True
    assert float(r4["mediana_leitura_ouro_s"]) <= float(r4["mediana_reprocessar_bronze_s"])


def test_verde_deduplicar_pedidos_mais_recentes(spark, modulo_alvo) -> None:
    """[VERDE] Verifica preservacao exata do evento mais recente em cada pedido duplicado."""
    mod, arq = modulo_alvo
    df_raw = gerar_lote_bruto_sujo(spark, n_base=1_000, lote_id="2026-06", particoes=2)
    df_bronze = ingerir_bronze(df_raw, lote_id="2026-06")
    df_dedup = chamar_exercicio(mod.deduplicar_pedidos_mais_recentes, "🟢 Aquecimento", arq, df_bronze)
    assert df_dedup.count() == 1_000
    ped0 = df_dedup.filter("id_pedido = 'PED-000000'").first()
    assert ped0["ts_atualizacao"] == "2026-06-15T12:00:00Z"


def test_amarelo_separar_prata_e_quarentena(spark, modulo_alvo) -> None:
    """[AMARELO] Verifica try_cast sob ANSI, broadcast left join e separacao da Quarentena."""
    mod, arq = modulo_alvo
    df_clientes = gerar_dimensao_clientes(spark, n_clientes=1_000)
    df_raw = gerar_lote_bruto_sujo(spark, n_base=500, lote_id="2026-06", particoes=2)
    df_dedup = ingerir_bronze(df_raw.filter("ts_atualizacao = '2026-06-15T12:00:00Z'"), lote_id="2026-06")
    df_prata, df_quarentena = chamar_exercicio(
        mod.separar_prata_e_quarentena, "🟡 Aplicação", arq, df_dedup, df_clientes
    )
    assert df_prata.count() == 470
    assert df_quarentena.count() == 30


def test_vermelho_executar_medalhao_ponta_a_ponta(spark, modulo_alvo) -> None:
    """[VERMELHO] Verifica esteira completa com reconciliacao contabil e log JSON."""
    mod, arq = modulo_alvo
    df_clientes = gerar_dimensao_clientes(spark, n_clientes=1_000)
    df_raw = gerar_lote_bruto_sujo(spark, n_base=1_000, lote_id="2026-06", particoes=2)
    cfg = ConfigMedalhao(ambiente="test", lote_id="2026-06", max_taxa_rejeicao=0.10)

    buf = io.StringIO()
    logger = logging.getLogger("cap19.teste.vermelho")
    logger.handlers.clear()
    logger.addHandler(logging.StreamHandler(buf))
    logger.setLevel(logging.INFO)
    logger.propagate = False

    res = chamar_exercicio(mod.executar_medalhao_ponta_a_ponta, "🔴 Desafio", arq, df_raw, df_clientes, cfg, logger)
    rec = res["reconciliacao"]
    assert rec["n_bronze"] == 1_050
    assert rec["n_duplicatas_removidas"] == 50
    assert rec["n_prata"] == 940
    assert rec["n_quarentena"] == 60
    assert rec["fechamento_ok"] is True
    assert json.loads(buf.getvalue().strip())["qualidade_aprovada"] is True

    # Valida que lote acima do teto max_taxa_rejeicao=0.05 dispara ValueError bloqueando a Ouro
    cfg_estrito = ConfigMedalhao(ambiente="test", lote_id="2026-06-estrito", max_taxa_rejeicao=0.05)
    with pytest.raises(ValueError, match="Publicacao da Ouro bloqueada"):
        chamar_exercicio(mod.executar_medalhao_ponta_a_ponta, "🔴 Desafio (bloqueio)", arq, df_raw, df_clientes, cfg_estrito, logger)
