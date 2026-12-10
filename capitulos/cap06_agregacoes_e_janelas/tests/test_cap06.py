"""Testes automatizados para exemplos e exercicios do Capitulo 6."""

from pathlib import Path
import pytest
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap06_agregacoes_e_janelas.exemplos import (
    ex01_groupby_agg_rollup,
    ex03_media_movel_rows_vs_range,
    ex04_quebre_janela_sem_particao,
    ex05_desconfie_da_ia,
)


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap06_agregacoes_e_janelas",
        "exercicios_cap06",
        "solucoes_cap06",
        usando_gabarito,
    )


def test_cap06_exemplos(spark) -> None:
    res1 = ex01_groupby_agg_rollup.resumir_rollup_regiao(spark)
    assert res1[0][0] == "Sudeste"
    assert res1[-1][0] == "TOTAL BRASIL"
    assert len(res1) == 6  # 5 regioes + Total Geral

    res3 = ex03_media_movel_rows_vs_range.demonstrar_ranking_e_janela_movel(spark)
    assert res3["ranking"][0] == ("Ana", 500.0, 1, 1, 1)
    assert res3["ranking"][1] == ("Bruno", 500.0, 2, 1, 1)
    assert res3["ranking"][2] == ("Carla", 300.0, 3, 3, 2)
    assert res3["media_movel"][3] == (4, 60.0, 36.67)

    plano4 = ex04_quebre_janela_sem_particao.demonstrar_janela_sem_particao(spark)
    assert "SinglePartition" in plano4


def test_cap06_chave_composta_deterministica(spark) -> None:
    df_multi = spark.createDataFrame(
        [
            ("54.812.046/0001-34", "SUB_A", "2026-11-27", 1.30, 100.0),
            ("54.812.046/0001-34", "SUB_A", "2026-11-30", 1.36, 120.0),
            ("54.812.046/0001-34", "SUB_B", "2026-11-30", 1.31, 90.0),
            ("11.111.111/0001-11", None, "2026-11-27", 2.00, 50.0),
            ("11.111.111/0001-11", None, "2026-11-30", 2.05, 55.0),
        ],
        schema="CNPJ_FUNDO_CLASSE STRING, ID_SUBCLASSE STRING, DT_COMPTC STRING, VL_QUOTA DOUBLE, VL_PATRIM_LIQ DOUBLE",
    )
    res_a = (
        ex05_desconfie_da_ia.via_window_deterministica(df_multi.repartition(2))
        .orderBy("CNPJ_FUNDO_CLASSE", "subclasse_chave")
    )
    res_b = (
        ex05_desconfie_da_ia.via_window_deterministica(df_multi.repartition(7))
        .orderBy("CNPJ_FUNDO_CLASSE", "subclasse_chave")
    )
    assert res_a.count() == 3  # 1 linha por (CNPJ_FUNDO_CLASSE, coalesce(ID_SUBCLASSE, ''))
    assertDataFrameEqual(res_a, res_b)


def test_verde_resumir_vendas_por_regiao(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    caminho = Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
    df_pedidos = spark.read.option("header", True).option("inferSchema", True).csv(str(caminho))
    df_obtido = chamar_exercicio(mod.resumir_vendas_por_regiao, "🟢 Aquecimento", arq, df_pedidos)
    assert df_obtido.columns == ["regiao", "qtd_pedidos", "faturamento"]
    assert df_obtido.count() == 5


def test_amarelo_ultimo_pedido_com_variacao(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [
            ("C1", "2026-10-01", 100.0),
            ("C1", "2026-11-10", 145.5),
            ("C2", "2026-11-05", 80.0),
        ],
        schema="id_cliente STRING, data_pedido STRING, valor DOUBLE",
    )
    obtido = chamar_exercicio(mod.ultimo_pedido_com_variacao, "🟡 Aplicação", arq, df_in)
    esperado = spark.createDataFrame(
        [("C1", "2026-11-10", 145.5, 100.0, 45.5), ("C2", "2026-11-05", 80.0, None, None)],
        schema="id_cliente STRING, data_pedido STRING, valor DOUBLE, valor_anterior DOUBLE, diferenca_anterior DOUBLE",
    )
    assertDataFrameEqual(obtido, esperado)


def test_vermelho_calcular_media_movel_3(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [("A", 1, 10.0), ("A", 2, 20.0), ("A", 3, 30.0), ("B", 1, 100.0)],
        schema="cnpj STRING, data INT, patrimonio DOUBLE",
    )
    obtido = chamar_exercicio(mod.calcular_media_movel_3, "🔴 Desafio", arq, df_in).orderBy("cnpj", "data")
    esperado = spark.createDataFrame(
        [("A", 1, 10.0, 10.0), ("A", 2, 20.0, 15.0), ("A", 3, 30.0, 20.0), ("B", 1, 100.0, 100.0)],
        schema="cnpj STRING, data INT, patrimonio DOUBLE, media_movel_3 DOUBLE",
    )
    assertDataFrameEqual(obtido, esperado)
