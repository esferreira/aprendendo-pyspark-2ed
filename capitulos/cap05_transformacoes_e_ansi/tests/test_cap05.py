"""Testes automatizados para exemplos e exercicios do Capitulo 5."""

import pytest
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.sessao import criar_sessao
from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap05_transformacoes_e_ansi.exemplos import (
    ex01_select_filter_when,
    ex02_withcolumn_em_laco,
    ex03_modo_ansi_spark4,
    ex04_desconfie_da_ia,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    sessao = criar_sessao("pytest_cap05", master="local[2]", particoes_shuffle=4)
    yield sessao
    sessao.stop()


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap05_transformacoes_e_ansi",
        "exercicios_cap05",
        "solucoes_cap05",
        usando_gabarito,
    )


def test_cap05_exemplos(spark) -> None:
    res1 = ex01_select_filter_when.classificar_pedidos(spark)
    assert sum(q for _, q in res1) == 11_082

    res2 = ex02_withcolumn_em_laco.comparar_laco_vs_select(spark, num_colunas=20, repeticoes=2)
    assert res2["tamanho_plano_withcolumns_chars"] <= res2["tamanho_plano_laco_chars"]

    res3 = ex03_modo_ansi_spark4.demonstrar_ansi_spark4(spark)
    assert res3["ansi_padrao"] == "true"
    assert "CAST_INVALID_INPUT" in str(res3["erro_cast"])
    assert "DIVIDE_BY_ZERO" in str(res3["erro_div"])
    assert "ARITHMETIC_OVERFLOW" in str(res3["erro_ovf"])
    assert "CAST_OVERFLOW" in str(res3["erro_cast_ovf"])
    assert res3["seguro_cast"] == [10, None]
    assert res3["seguro_div"] == [50.0, None]
    assert res3["seguro_add"] == [None]
    assert res3["seguro_cast_ovf"] == [None]

    res4 = ex04_desconfie_da_ia.comparar_ansi_desligado_vs_seguro(spark)
    assert res4["resultado_seguro_auditado"][1] == ("P2", None, True)


def test_verde_calcular_desconto_e_classe(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [(1, 3, 200.0), (2, 1, 100.0)],
        ["id", "quantidade", "preco_unitario"],
    )
    obtido = chamar_exercicio(mod.calcular_desconto_e_classe, "🟢 Aquecimento", arq, df_in)
    esperado = spark.createDataFrame(
        [(1, 3, 200.0, 600.0, "Premium"), (2, 1, 100.0, 100.0, "Padrao")],
        schema="id BIGINT, quantidade BIGINT, preco_unitario DOUBLE, total_bruto DOUBLE, categoria_valor STRING NOT NULL",
    )
    assertDataFrameEqual(obtido, esperado)


def test_amarelo_ticket_medio_seguro(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [("Ana", 300.0, 3), ("Bruno", 100.0, 0)],
        schema="vendedor STRING, receita DOUBLE, qtd_vendas INT",
    )
    obtido = chamar_exercicio(mod.ticket_medio_seguro, "🟡 Aplicação", arq, df_in)
    esperado = spark.createDataFrame(
        [("Ana", 300.0, 3, 100.0, False), ("Bruno", 100.0, 0, None, True)],
        schema="vendedor STRING, receita DOUBLE, qtd_vendas INT, ticket_medio DOUBLE, sem_vendas BOOLEAN",
    )
    assertDataFrameEqual(obtido, esperado)


def test_vermelho_converter_e_auditar_inteiros(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [("42",), ("N/A",), ("9999999999999",), ("15",), (None,)],
        schema="codigo_num STRING",
    )
    res = chamar_exercicio(mod.converter_e_auditar_inteiros, "🔴 Desafio", arq, df_in)
    assert res["convertidos_validos"] == 2
    assert res["descartados"] == 2
