"""Testes automatizados para exemplos e exercicios do Capitulo 1."""

import json
from pathlib import Path
import subprocess
import sys

import pytest
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap01_por_que_o_spark_existe.exemplos import ex02_custo_fixo_pequeno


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
    """Roda em subprocesso isolado para nao parar a SparkSession compartilhada."""
    codigo = (
        "import json; "
        "from capitulos.cap01_por_que_o_spark_existe.exemplos.ex03_quebre_sessao_em_laco "
        "import medir_sessao_em_laco; "
        "print('RESULTADO_JSON:' + json.dumps(medir_sessao_em_laco(num_arquivos=2)))"
    )
    proc = subprocess.run(
        [sys.executable, "-c", codigo],
        cwd=Path(__file__).resolve().parents[3],
        capture_output=True,
        text=True,
        check=True,
    )
    linha = next(
        ln for ln in proc.stdout.splitlines() if ln.startswith("RESULTADO_JSON:")
    )
    res = json.loads(linha.split("RESULTADO_JSON:", 1)[1])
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
