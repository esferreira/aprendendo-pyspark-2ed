"""Testes automatizados para exemplos e exercicios do Capitulo 18."""

from __future__ import annotations

import pytest

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap18_pandas_api_e_mllib.exemplos import (
    ex01_pandas_api_indice_distribuido,
    ex02_mllib_pipeline_classico,
    ex03_mllib_no_spark_connect,
    ex04_spark_agrega_modelo_local,
    ex05_quebre_e_desconfie_da_ia,
)
from capitulos.cap18_pandas_api_e_mllib.exemplos._comum_cap18 import (
    agregar_features_clientes,
    gerar_transacoes_clientes,
)


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap18_pandas_api_e_mllib",
        "exercicios_cap18",
        "solucoes_cap18",
        usando_gabarito,
    )


def test_cap18_ex01_ex02_ex04_ex05(spark) -> None:
    """Valida benchmark pandas API (ex01), Pipeline ML (ex02), local vs Spark (ex04) e quebras (ex05)."""
    r1 = ex01_pandas_api_indice_distribuido.demonstrar_indice_pandas_api(spark, n_linhas=20_000)
    assert r1["opcoes_padrao"]["default_index_type"] == "distributed-sequence"
    assert r1["tem_window_em_sequence"] is True
    assert r1["tem_join_em_ops_diff_frames"] is True
    assert r1["valores_equivalentes"] is True

    r2 = ex02_mllib_pipeline_classico.demonstrar_pipeline_mllib(spark)
    assert r2["n_clientes_total"] == 2_000
    assert float(r2["auc_roc"]) >= 0.90
    assert float(r2["acuracia_teste"]) >= 0.85

    r4 = ex04_spark_agrega_modelo_local.demonstrar_agregar_spark_modelar_local(spark)
    assert r4["n_eventos"] == 100_000
    assert r4["n_clientes"] == 2_000
    assert float(r4["mediana_to_pandas_s"]) > 0
    assert float(r4["mediana_local_total_s"]) >= float(r4["mediana_to_pandas_s"])
    assert float(r4["acuracia_mllib"]) >= 0.85
    assert float(r4["acuracia_numpy"]) >= 0.85

    r5 = ex05_quebre_e_desconfie_da_ia.executar_quebras_e_ia(spark)
    assert r5["erro_sem_vetor"] != ""
    assert "Unseen label" in str(r5["erro_categoria_inedita"])
    assert "ops_on_diff_frames" in str(r5["erro_diff_frames"])
    assert r5["houve_vazamento_na_ia"] is True


def test_cap18_ex03_mllib_spark_connect() -> None:
    """Valida Pipeline pyspark.ml em processo Spark Connect local[2] vs chamada real pyspark.mllib."""
    r3 = ex03_mllib_no_spark_connect.demonstrar_ml_no_spark_connect()
    assert r3["is_remote"] is True
    assert "connect" in str(r3["classe_sessao"])
    assert 0.75 <= float(r3["acuracia_connect"]) < 1.0
    assert "PySparkNotImplementedError" in str(r3["erro_mllib_connect"])


def test_verde_resumir_com_indice_seguro(spark, modulo_alvo) -> None:
    """[VERDE] Verifica resumo agregado via pyspark.pandas com indice distributed."""
    mod, arq = modulo_alvo
    df = gerar_transacoes_clientes(spark, n_linhas=12_000, n_clientes=2_000, particoes=2)
    esperado = {
        str(r["segmento"]): float(r["media_valor"])
        for r in df.groupBy("segmento")
        .agg({"valor": "avg"})
        .withColumnRenamed("avg(valor)", "media_valor")
        .collect()
    }
    esperado = {k: round(v, 2) for k, v in sorted(esperado.items())}
    res = chamar_exercicio(mod.resumir_com_indice_seguro, "🟢 Aquecimento", arq, df)
    assert set(res.keys()) == {"Corporativo", "Parceiro", "Varejo"}
    assert res == esperado


def test_amarelo_treinar_e_avaliar_churn(spark, modulo_alvo) -> None:
    """[AMARELO] Verifica Pipeline completo pyspark.ml ajustado apenas no treino."""
    mod, arq = modulo_alvo
    df_ev = gerar_transacoes_clientes(spark, n_linhas=20_000, n_clientes=500, particoes=2)
    df_cli = agregar_features_clientes(df_ev)
    res = chamar_exercicio(mod.treinar_e_avaliar_churn, "🟡 Aplicação", arq, df_cli)
    assert float(res["auc_roc"]) >= 0.90
    assert float(res["acuracia"]) >= 0.85
    assert int(res["n_teste"]) > 50


def test_vermelho_decidir_estrategia_e_modelar(spark, modulo_alvo) -> None:
    """[VERMELHO] Verifica roteamento para NumPy local e para pyspark.ml conforme limiar."""
    mod, arq = modulo_alvo
    df_ev = gerar_transacoes_clientes(spark, n_linhas=15_000, n_clientes=300, particoes=2)

    res_local = chamar_exercicio(mod.decidir_estrategia_e_modelar, "🔴 Desafio (local)", arq, df_ev, 500)
    assert res_local["modo"] == "local_numpy"
    assert res_local["n_agregado"] == 300
    assert float(res_local["acuracia"]) >= 0.85

    res_spark = chamar_exercicio(mod.decidir_estrategia_e_modelar, "🔴 Desafio (Spark)", arq, df_ev, 100)
    assert res_spark["modo"] == "mllib_spark"
    assert res_spark["n_agregado"] == 300
    assert float(res_spark["acuracia"]) >= 0.85
