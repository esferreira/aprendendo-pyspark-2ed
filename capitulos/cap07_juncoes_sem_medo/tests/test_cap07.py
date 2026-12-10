"""Testes automatizados para exemplos e exercicios do Capitulo 7."""

import pytest
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.sessao import criar_sessao
from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap07_juncoes_sem_medo.exemplos import (
    ex02_semi_anti_e_nulos,
    ex03_broadcast_join_plano,
    ex04_quebre_filtro_pos_left_join,
    ex05_desconfie_da_ia,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    sessao = criar_sessao("pytest_cap07", master="local[*]", particoes_shuffle=4)
    yield sessao
    sessao.stop()


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap07_juncoes_sem_medo",
        "exercicios_cap07",
        "solucoes_cap07",
        usando_gabarito,
    )


def test_cap07_exemplos(spark) -> None:
    res2 = ex02_semi_anti_e_nulos.demonstrar_semi_anti_e_nulos(spark)
    assert res2["left_semi"] == [("P1", "C1")]
    assert res2["left_anti"] == [("P2", "C9"), ("P3", None)]
    assert res2["inner_igual_padrao"] == 2
    assert res2["inner_eqNullSafe"] == 3

    planos3 = ex03_broadcast_join_plano.comparar_estrategias_join(spark)
    assert "SortMergeJoin" in planos3["plano_sort_merge"]
    assert "BroadcastHashJoin" in planos3["plano_broadcast"]

    res4 = ex04_quebre_filtro_pos_left_join.demonstrar_armadilhas_join(spark)
    assert res4["qtd_left"] == 2
    assert res4["qtd_apos_where"] == 1
    assert res4["qtd_left_correto"] == 2
    assert "AMBIGUOUS_REFERENCE" in str(res4["erro_ambiguidade"])

    res5 = ex05_desconfie_da_ia.comparar_join_ia_vs_auditado(spark)
    assert res5["faturamento_ia"] > res5["faturamento_real"]
    assert res5["faturamento_ok"] == res5["faturamento_real"]


def test_verde_listar_vendas_sem_cadastro(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_v = spark.createDataFrame(
        [("V1", "C1", 50.0), ("V2", "C9", 80.0)],
        ["id_venda", "id_cliente", "valor"],
    )
    df_c = spark.createDataFrame([("C1", "Ana")], ["id_cliente", "nome"])
    obtido = chamar_exercicio(mod.listar_vendas_sem_cadastro, "🟢 Aquecimento", arq, df_v, df_c)
    esperado = spark.createDataFrame([("C9", "V2", 80.0)], ["id_cliente", "id_venda", "valor"])
    assertDataFrameEqual(obtido, esperado)


def test_amarelo_enriquecer_vendas_seguro(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_v = spark.createDataFrame([("V1", "C1", 100.0), ("V2", "C2", 50.0)], ["id_venda", "id_cliente", "valor"])
    df_hist = spark.createDataFrame(
        [("C1", "SP", "2026-01-01"), ("C1", "PR", "2026-06-01")],
        ["id_cliente", "uf", "data_atualizacao"],
    )
    obtido = chamar_exercicio(mod.enriquecer_vendas_seguro, "🟡 Aplicação", arq, df_v, df_hist)
    esperado = spark.createDataFrame(
        [("V1", "C1", 100.0, "PR"), ("V2", "C2", 50.0, None)],
        schema="id_venda STRING, id_cliente STRING, valor DOUBLE, uf STRING",
    )
    assertDataFrameEqual(obtido, esperado)


def test_vermelho_juntar_clientes_ativos_preservando_vendas(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_v = spark.createDataFrame([("V1", "C1", 100.0), ("V2", "C2", 200.0)], ["id_venda", "id_cliente", "valor"])
    df_c = spark.createDataFrame(
        [("C1", "Ouro", True), ("C2", "Prata", False)],
        ["id_cliente", "categoria_vip", "ativo"],
    )
    res = chamar_exercicio(mod.juntar_clientes_ativos_preservando_vendas, "🔴 Desafio", arq, df_v, df_c)
    esperado = spark.createDataFrame(
        [("V1", 100.0, "Ouro"), ("V2", 200.0, None)],
        schema="id_venda STRING, valor DOUBLE, categoria_vip STRING",
    )
    assertDataFrameEqual(res["df_resultado"], esperado)
    assert res["soma_total"] == 300.0
