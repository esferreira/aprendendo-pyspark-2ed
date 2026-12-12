"""Testes automatizados para exemplos e exercicios do Capitulo 15."""

from __future__ import annotations

import os
from pathlib import Path
import sys

import pytest

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap15_structured_streaming.exemplos import (
    ex01_tabela_infinita_e_available_now,
    ex02_watermark_e_eventos_atrasados,
    ex03_processing_time_e_modos_de_saida,
    ex04_checkpoint_falhas_e_dedup,
    ex05_quebre_e_desconfie_da_ia,
)
from capitulos.cap15_structured_streaming.exemplos._comum_cap15 import escrever_lote_json

PULAR_STREAMING_WINDOWS = pytest.mark.skipif(
    sys.platform == "win32" and not os.environ.get("HADOOP_HOME"),
    reason=(
        "Structured Streaming com checkpoint em disco no Windows exige HADOOP_HOME; "
        "execute no Docker do livro: "
        'docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed '
        "uv run --no-sync pytest capitulos/cap15_structured_streaming/tests -v"
    ),
)


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap15_structured_streaming",
        "exercicios_cap15",
        "solucoes_cap15",
        usando_gabarito,
    )


@PULAR_STREAMING_WINDOWS
def test_cap15_ex01_ex02_ex04(spark, tmp_path: Path) -> None:
    """Valida tabela infinita incremental (ex01), watermark (ex02) e checkpoint/dedup (ex04)."""
    r1 = ex01_tabela_infinita_e_available_now.demonstrar_tabela_infinita(spark, tmp_path / "ex01")
    assert r1["ativa_apos_execucao"] is False
    assert r1["rodada1_input_rows"] == 4
    assert r1["rodada2_input_rows"] == 3
    assert r1["rodada3_input_rows"] == 0
    assert r1["rodada3_total_destino"] == 7
    assert "0" in r1["checkpoint_arvore"]["offsets"]

    r2 = ex02_watermark_e_eventos_atrasados.demonstrar_watermark_e_atrasos(spark, tmp_path / "ex02")
    assert r2["total_descartados_watermark"] >= 1
    assert any(j["inicio"] == "10:00" and j["qtd_pedidos"] == 4 and j["receita"] == 500.0 for j in r2["janelas_emitidas"])

    r4 = ex04_checkpoint_falhas_e_dedup.demonstrar_checkpoint_e_deduplicacao(spark, tmp_path / "ex04")
    assert r4["qtd_apos_lote1"] == 3
    assert r4["qtd_final_mesmo_checkpoint"] == 5
    assert r4["qtd_apos_trocar_checkpoint"] == 10


@PULAR_STREAMING_WINDOWS
def test_cap15_ex03_ex05(spark, tmp_path: Path) -> None:
    """Valida processingTime/modos (ex03) e quebras + availableNow vs batch (ex05)."""
    r3 = ex03_processing_time_e_modos_de_saida.demonstrar_triggers_e_modos(spark, tmp_path / "ex03")
    assert r3["processing_time_total"] == 5
    assert len(r3["modos_complete"][1]["linhas"]) == 3
    assert len(r3["modos_update"][1]["linhas"]) == 2
    assert r3["erro_append_sem_watermark"] != ""

    r5 = ex05_quebre_e_desconfie_da_ia.executar_quebras_e_ia(
        spark,
        tmp_path / "ex05",
        arquivos_iniciais=4,
        linhas_por_arquivo=200,
        rodadas=2,
        rodar_cenario_pequeno=False,
    )
    assert r5["erro_sem_schema"] != ""
    assert r5["erro_append_sem_wm"] != ""
    assert r5["linhas_lidas_ia"] == 1200
    assert r5["linhas_lidas_available_now"] == 200
    assert r5["total_final_ia"] == r5["total_final_available_now"] == 1200
    assert r5["ativa_apos_available_now"] is False


@PULAR_STREAMING_WINDOWS
def test_verde_ingerir_incremental_available_now(spark, modulo_alvo, tmp_path: Path) -> None:
    """[VERDE] Verifica ingestao incremental em duas chamadas com availableNow=True."""
    mod, arq = modulo_alvo
    ent = tmp_path / "ent_v"
    sai = tmp_path / "sai_v"
    ckpt = tmp_path / "ckpt_v"
    escrever_lote_json(
        ent,
        "v1.json",
        [{"id_pedido": "V-1", "cliente": "Ana", "categoria": "Livros", "valor": 100.0, "event_time": "2026-11-10T10:01:00Z"}],
    )
    r1 = chamar_exercicio(mod.ingerir_incremental_available_now, "🟢 Aquecimento", arq, spark, ent, sai, ckpt)
    assert r1["input_rows"] == 1
    assert r1["total_destino"] == 1
    assert r1["ativa"] is False

    escrever_lote_json(
        ent,
        "v2.json",
        [{"id_pedido": "V-2", "cliente": "Bia", "categoria": "Livros", "valor": 50.0, "event_time": "2026-11-10T10:02:00Z"}],
    )
    r2 = chamar_exercicio(mod.ingerir_incremental_available_now, "🟢 Aquecimento", arq, spark, ent, sai, ckpt)
    assert r2["input_rows"] == 1
    assert r2["total_destino"] == 2


@PULAR_STREAMING_WINDOWS
def test_amarelo_agregar_janelas_com_watermark(spark, modulo_alvo, tmp_path: Path) -> None:
    """[AMARELO] Verifica fechamento de janelas de 10 minutos e descarte por watermark."""
    mod, arq = modulo_alvo
    ent = tmp_path / "ent_a"
    sai = tmp_path / "sai_a"
    ckpt = tmp_path / "ckpt_a"
    escrever_lote_json(
        ent,
        "a1.json",
        [
            {"id_pedido": "A-1", "cliente": "Ana", "categoria": "Livros", "valor": 30.0, "event_time": "2026-11-10T10:02:00Z"},
            {"id_pedido": "A-2", "cliente": "Bia", "categoria": "Livros", "valor": 70.0, "event_time": "2026-11-10T10:07:00Z"},
        ],
    )
    escrever_lote_json(
        ent,
        "a2.json",
        [
            {"id_pedido": "A-3", "cliente": "Caio", "categoria": "Livros", "valor": 50.0, "event_time": "2026-11-10T10:25:00Z"},
        ],
    )
    escrever_lote_json(
        ent,
        "a3.json",
        [
            {"id_pedido": "A-4", "cliente": "Duda", "categoria": "Livros", "valor": 20.0, "event_time": "2026-11-10T10:26:00Z"},
        ],
    )
    escrever_lote_json(
        ent,
        "a4.json",
        [
            {"id_pedido": "A-5", "cliente": "Edu", "categoria": "Livros", "valor": 999.0, "event_time": "2026-11-10T10:01:00Z"},
            {"id_pedido": "A-6", "cliente": "Fabi", "categoria": "Livros", "valor": 10.0, "event_time": "2026-11-10T10:35:00Z"},
        ],
    )
    res = chamar_exercicio(mod.agregar_janelas_com_watermark, "🟡 Aplicação", arq, spark, ent, sai, ckpt)
    assert res["descartados"] >= 1
    assert len(res["linhas"]) >= 1
    assert int(res["linhas"][0]["qtd_pedidos"]) == 2
    assert float(res["linhas"][0]["receita"]) == pytest.approx(100.0)


@PULAR_STREAMING_WINDOWS
def test_vermelho_deduplicar_e_persistir_stream(spark, modulo_alvo, tmp_path: Path) -> None:
    """[VERMELHO] Verifica dropDuplicatesWithinWatermark preservado pelo mesmo checkpoint."""
    mod, arq = modulo_alvo
    ent = tmp_path / "ent_r"
    sai = tmp_path / "sai_r"
    ckpt = tmp_path / "ckpt_r"
    escrever_lote_json(
        ent,
        "r1.json",
        [
            {"id_pedido": "R-1", "cliente": "Ana", "categoria": "Moveis", "valor": 200.0, "event_time": "2026-11-10T10:01:00Z"},
            {"id_pedido": "R-2", "cliente": "Bia", "categoria": "Moveis", "valor": 300.0, "event_time": "2026-11-10T10:02:00Z"},
        ],
    )
    r1 = chamar_exercicio(mod.deduplicar_e_persistir_stream, "🔴 Desafio", arq, spark, ent, sai, ckpt)
    assert r1["total"] == 2

    escrever_lote_json(
        ent,
        "r2.json",
        [
            {"id_pedido": "R-2", "cliente": "Bia", "categoria": "Moveis", "valor": 300.0, "event_time": "2026-11-10T10:05:00Z"},
            {"id_pedido": "R-3", "cliente": "Caio", "categoria": "Moveis", "valor": 400.0, "event_time": "2026-11-10T10:08:00Z"},
        ],
    )
    r2 = chamar_exercicio(mod.deduplicar_e_persistir_stream, "🔴 Desafio", arq, spark, ent, sai, ckpt)
    assert r2["total"] == 3
    assert r2["ids"] == ["R-1", "R-2", "R-3"]
