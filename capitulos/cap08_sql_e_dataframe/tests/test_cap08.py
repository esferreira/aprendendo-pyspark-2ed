"""Testes automatizados para exemplos e exercicios do Capitulo 8."""

from pathlib import Path
import pytest
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.sessao import criar_sessao
from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap08_sql_e_dataframe.exemplos import (
    ex01_mesmo_plano_sql_vs_df,
    ex02_sql_parametrizado_seguro,
    ex03_sql_pipe_syntax_spark4,
    ex04_quebre_view_e_injecao,
    ex05_desconfie_da_ia,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    sessao = criar_sessao("pytest_cap08", master="local[*]", particoes_shuffle=4)
    yield sessao
    sessao.stop()


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap08_sql_e_dataframe",
        "exercicios_cap08",
        "solucoes_cap08",
        usando_gabarito,
    )


def test_cap08_exemplos(spark) -> None:
    res1 = ex01_mesmo_plano_sql_vs_df.comparar_planos_sql_vs_df(spark)
    assert res1["resultados_iguais"] is True
    assert res1["planos_identicos"] is True

    res2 = ex02_sql_parametrizado_seguro.consultar_pedidos_parametrizado(spark)
    assert len(res2) > 0

    res3 = ex03_sql_pipe_syntax_spark4.consultar_com_sql_pipe(spark)
    assert sum(q for _, q, _ in res3) == 11_082

    res4 = ex04_quebre_view_e_injecao.demonstrar_erros_sql(spark)
    assert "TABLE_OR_VIEW_NOT_FOUND" in str(res4["erro_view"])
    assert res4["qtd_fstring_vulneravel"] == 2
    assert res4["qtd_args_seguro"] == 0

    res5 = ex05_desconfie_da_ia.comparar_sql_ia_vs_seguro(spark, "Sul' OR '1'='1")
    assert res5["qtd_ia"] == 2
    assert res5["qtd_sql_seguro"] == 0
    assert res5["qtd_api_seguro"] == 0


def test_verde_filtrar_pedidos_sql_seguro(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [("P1", "Sul", 2, 50.0, "entregue"), ("P2", "Norte", 1, 80.0, "entregue")],
        ["id_pedido", "regiao", "quantidade", "preco_unitario", "status"],
    )
    obtido = chamar_exercicio(mod.filtrar_pedidos_sql_seguro, "🟢 Aquecimento", arq, spark, df_in, "Sul")
    esperado = spark.createDataFrame([("P1", 100.0)], ["id_pedido", "valor_total"])
    assertDataFrameEqual(obtido, esperado)

    # Entrada maliciosa nao deve vazar linhas
    vazio = chamar_exercicio(mod.filtrar_pedidos_sql_seguro, "🟢 Aquecimento", arq, spark, df_in, "Sul' OR '1'='1")
    assert vazio.count() == 0


def test_amarelo_resumir_com_pipe_sql(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [("P1", "Sul", "entregue"), ("P2", "Sul", "cancelado"), ("P3", "Norte", "entregue")],
        ["id_pedido", "regiao", "status"],
    )
    obtido = chamar_exercicio(mod.resumir_com_pipe_sql, "🟡 Aplicação", arq, spark, df_in)
    esperado = spark.createDataFrame(
        [("Norte", 1), ("Sul", 1)],
        schema="regiao STRING, qtd_entregues BIGINT NOT NULL",
    )
    assertDataFrameEqual(obtido, esperado)


def test_vermelho_provar_equivalencia_sql_df(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    caminho = Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
    df_pedidos = spark.read.option("header", True).option("inferSchema", True).csv(str(caminho))
    res = chamar_exercicio(mod.provar_equivalencia_sql_df, "🔴 Desafio", arq, spark, df_pedidos)
    assert res["planos_iguais"] is True
    assert res["df_resultado"].count() > 0
