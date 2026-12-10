"""Testes automatizados para exemplos e exercicios do Capitulo 1."""

from pathlib import Path
import pytest
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.sessao import criar_sessao
from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap01_por_que_o_spark_existe.exemplos import (
    ex02_custo_fixo_pequeno,
    ex03_quebre_sessao_em_laco,
)


@pytest.fixture(scope="function")
def spark() -> SparkSession:
    sessao = criar_sessao("pytest_cap01", master="local[*]", particoes_shuffle=4)
    yield sessao
    sessao.stop()


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap01_por_que_o_spark_existe",
        "exercicios_cap01",
        "solucoes_cap01",
        usando_gabarito,
    )


def test_ex02_comparativo_base_pequena(spark) -> None:
    res = ex02_custo_fixo_pequeno.comparar_base_pequena(spark, repeticoes=2)
    med = res["medianas_s"]
    assert res["resultados_batem"] is True
    assert set(med.keys()) == {"duckdb", "polars", "pandas", "pyspark"}
    assert all(v > 0 for v in med.values())


def test_ex03_sessao_em_laco() -> None:
    res = ex03_quebre_sessao_em_laco.medir_sessao_em_laco(num_arquivos=2)
    assert res["total_laco"] == res["total_unico"]
    assert res["tempo_laco_s"] > res["tempo_unico_s"]


def test_verde_recomendar_ferramenta(modulo_alvo) -> None:
    mod, arq = modulo_alvo
    assert (
        chamar_exercicio(mod.recomendar_ferramenta, "🟢 Aquecimento", arq, 0.2, False, False)
        in {"pandas", "duckdb_ou_polars"}
    )
    assert (
        chamar_exercicio(mod.recomendar_ferramenta, "🟢 Aquecimento", arq, 80.0, True, True)
        == "pyspark"
    )


def test_amarelo_resumir_entregues_pyspark(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    caminho = Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
    df_pedidos = spark.read.option("header", True).option("inferSchema", True).csv(str(caminho))
    df_obtido = chamar_exercicio(mod.resumir_entregues_pyspark, "🟡 Aplicação", arq, df_pedidos)
    assert df_obtido.columns == ["regiao", "qtd_entregues"]
    assert df_obtido.count() == 5

    df_mini = spark.createDataFrame(
        [("P1", "Sul", "entregue"), ("P2", "Sul", "cancelado"), ("P3", "Norte", "entregue")],
        ["id_pedido", "regiao", "status"],
    )
    obtido_mini = chamar_exercicio(mod.resumir_entregues_pyspark, "🟡 Aplicação", arq, df_mini)
    esperado_mini = spark.createDataFrame(
        [("Norte", 1), ("Sul", 1)],
        schema="regiao STRING, qtd_entregues BIGINT NOT NULL",
    )
    assertDataFrameEqual(obtido_mini, esperado_mini)


def test_vermelho_diagnosticar_antipadrao_sessao(modulo_alvo) -> None:
    mod, arq = modulo_alvo
    res = chamar_exercicio(mod.diagnosticar_antipadrao_sessao, "🔴 Desafio", arq, 50, 4.0)
    assert res["desperdicio_s"] == 196.0
    assert res["recomendacao"] == "sessao_unica_ou_motor_local"
