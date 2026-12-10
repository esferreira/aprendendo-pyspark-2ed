"""Testes automatizados para exemplos e exercicios do Capitulo 2."""

from pathlib import Path
import pytest
from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao
from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap02_montando_o_laboratorio.exemplos import (
    ex01_ola_spark,
    ex03_teste_escrita_windows,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    sessao = criar_sessao("pytest_cap02", master="local[2]", particoes_shuffle=4)
    yield sessao
    sessao.stop()


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap02_montando_o_laboratorio",
        "exercicios_cap02",
        "solucoes_cap02",
        usando_gabarito,
    )


def test_ex01_ola_spark(spark) -> None:
    df = ex01_ola_spark.executar_ola_spark(spark)
    assert df.count() == 4


def test_ex03_escrita_windows_nao_trava_testes(spark) -> None:
    ok, detalhe = ex03_teste_escrita_windows.testar_escrita_parquet(spark)
    # Em Linux/macOS/CI ou Windows com winutils, ok=True; no Windows sem winutils,
    # retorna ok=False com detalhe explicativo contendo HADOOP_HOME.
    assert isinstance(ok, bool)
    assert len(detalhe) > 0


def test_verde_criar_dataframe_cidades(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df = chamar_exercicio(mod.criar_dataframe_cidades, "🟢 Aquecimento", arq, spark)
    assert df.columns == ["cidade", "uf", "populacao"]
    assert df.count() == 3


def test_amarelo_resumo_ambiente_sessao(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    res = chamar_exercicio(mod.resumo_ambiente_sessao, "🟡 Aplicação", arq, spark)
    assert str(res["versao_spark"]).startswith("4.3")
    assert res["particoes_shuffle"] == 4
    assert res["contagem_teste"] == 2


def test_vermelho_diagnosticar_sessao(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    res = chamar_exercicio(mod.diagnosticar_sessao, "🔴 Desafio", arq, spark)
    assert str(res["versao"]).startswith("4.3")
    assert res["modo"] == "classico"
    assert res["linhas_validacao"] == 3
