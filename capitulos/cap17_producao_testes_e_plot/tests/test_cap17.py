"""Testes automatizados para exemplos e exercicios do Capitulo 17."""

from __future__ import annotations

import io
import json
import logging
from pathlib import Path

import pytest

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap17_producao_testes_e_plot.exemplos import (
    ex01_separacao_transformacoes_puras,
    ex02_testes_nativos_assert_dataframe,
    ex03_visualizacao_rapida_dataframe_plot,
    ex04_configuracao_logging_e_ci,
    ex05_quebre_e_desconfie_da_ia,
)
from capitulos.cap17_producao_testes_e_plot.exemplos._pipeline_producao import gerar_eventos_producao


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap17_producao_testes_e_plot",
        "exercicios_cap17",
        "solucoes_cap17",
        usando_gabarito,
    )


def test_cap17_ex01_ex02_ex04_ex05(spark) -> None:
    """Valida pipeline puro (ex01), assertivas nativas (ex02), logging/CI (ex04) e quebras (ex05)."""
    r1 = ex01_separacao_transformacoes_puras.demonstrar_separacao_pura(spark)
    assert [l["categoria"] for l in r1["linhas_dev"]] == ["Eletronicos", "Livros", "Moveis"]
    assert r1["linhas_dev"][0]["receita_liquida"] == 454.5
    assert r1["linhas_prod"][0]["qtd_pedidos"] == 1

    r2 = ex02_testes_nativos_assert_dataframe.demonstrar_assertivas_nativas(spark)
    assert r2["schema_aprovado"] is True
    assert r2["dataframe_aprovado"] is True
    assert "PySparkAssertionError" in str(r2["diff_capturado"])

    r4 = ex04_configuracao_logging_e_ci.demonstrar_config_logging_e_ci(spark)
    assert len(r4["logs_json"]) == 2
    assert r4["passos_ci"] == {"java_21": True, "uv_sync_frozen": True, "pytest_gabarito": True}

    r5 = ex05_quebre_e_desconfie_da_ia.executar_quebras_e_ia(spark)
    assert "PySparkAssertionError" in str(r5["erro_schema"])
    assert "PySparkAssertionError" in str(r5["erro_ordem"])
    assert "UNSUPPORTED_PLOT_BACKEND" in str(r5["erro_backend"])
    assert r5["ia_topandas_equals"] is False
    assert r5["auditado_assert_df_igual"] is True


def test_cap17_ex03_dataframe_plot(spark, tmp_path: Path) -> None:
    """Valida geracao real de figuras Plotly e corte silencioso por max_rows em df.plot.bar."""
    r3 = ex03_visualizacao_rapida_dataframe_plot.demonstrar_dataframe_plot(spark, tmp_path / "plot")
    assert r3["categorias_bar"] == ["Eletronicos", "Livros", "Moveis"]
    assert r3["receitas_bar"] == [454.5, 180.0, 1125.0]
    assert r3["traces_hist"] >= 1
    assert r3["html_salvo"] is True
    assert int(r3["html_bytes"]) > 500
    assert r3["truncado_sem_ordenar"] is True
    assert len(r3["categorias_truncadas"]) == 3
    assert r3["categorias_top3_ordenado"] == ["Cat_06", "Cat_05", "Cat_04"]
    assert r3["receitas_top3_ordenado"] == [1200.0, 800.0, 400.0]


def test_verde_filtrar_e_padronizar_pedidos(spark, modulo_alvo) -> None:
    """[VERDE] Verifica filtro de pagos + piso de valor + padronizacao de texto."""
    mod, arq = modulo_alvo
    df = gerar_eventos_producao(spark)
    df_out = chamar_exercicio(mod.filtrar_e_padronizar_pedidos, "🟢 Aquecimento", arq, df, 10.0)
    linhas = sorted((r["id_pedido"], r["uf"], r["categoria"]) for r in df_out.collect())
    assert linhas == [
        ("PR-01", "SP", "Eletronicos"),
        ("PR-02", "RJ", "Livros"),
        ("PR-03", "SP", "Livros"),
        ("PR-04", "MG", "Moveis"),
        ("PR-07", "PR", "Moveis"),
    ]


def test_amarelo_validar_contrato_e_resumir(spark, modulo_alvo) -> None:
    """[AMARELO] Verifica composicao com transform() e assertSchemaEqual/assertDataFrameEqual."""
    mod, arq = modulo_alvo
    df = gerar_eventos_producao(spark)
    # Com valor_minimo=0 no exercicio amarelo, Eletronicos inclui PR-05 (5.0 -> 4.5) somando 454.5 e 2 pedidos
    df_esperado_dev = spark.createDataFrame(
        [
            ("Moveis", 2, 1125.0),
            ("Livros", 2, 180.0),
            ("Eletronicos", 2, 454.5),
        ],
        schema=["categoria", "qtd_pedidos", "receita_liquida"],
    )
    df_res = chamar_exercicio(mod.validar_contrato_e_resumir, "🟡 Aplicação", arq, df, df_esperado_dev, 0.10)
    assert df_res.count() == 3


def test_vermelho_executar_job_observavel_com_plot(spark, modulo_alvo, tmp_path: Path) -> None:
    """[VERMELHO] Verifica pipeline parametrizado por env, plot HTML e log JSON estruturado."""
    mod, arq = modulo_alvo
    df = gerar_eventos_producao(spark)
    buf = io.StringIO()
    logger = logging.getLogger("cap17.teste.vermelho")
    logger.handlers.clear()
    logger.addHandler(logging.StreamHandler(buf))
    logger.setLevel(logging.INFO)
    logger.propagate = False

    res = chamar_exercicio(
        mod.executar_job_observavel_com_plot,
        "🔴 Desafio",
        arq,
        df,
        tmp_path / "job_out",
        {"PIPELINE_AMBIENTE": "prod", "PIPELINE_VALOR_MINIMO": "10.0"},
        logger,
    )
    assert res["ambiente"] == "prod"
    html_path = Path(res["html_path"])
    assert html_path.exists()
    dados_log = json.loads(str(res["log_json"]))
    assert dados_log["ambiente"] == "prod"
    assert dados_log["categorias"] == 3
