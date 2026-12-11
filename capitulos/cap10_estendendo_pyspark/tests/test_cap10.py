"""Testes automatizados para exemplos e exercicios do Capitulo 10."""

from pathlib import Path
import pytest
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap10_estendendo_pyspark.exemplos import (
    ex01_benchmark_udf_spark43,
    ex02_python_udtf,
    ex03_python_data_source,
    ex04_quebre_udf_e_datasource,
    ex05_desconfie_da_ia,
)


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap10_estendendo_pyspark",
        "exercicios_cap10",
        "solucoes_cap10",
        usando_gabarito,
    )


def test_cap10_exemplos(spark, tmp_path: Path) -> None:
    df_amostra_bench = spark.range(0, 5_000).selectExpr(
        "CAST((id % 100) * 100.0 AS DOUBLE) AS CAPTC_DIA",
        "CAST((id % 70) * 80.0 AS DOUBLE) AS RESG_DIA",
        "CAST(CASE WHEN id % 11 = 0 THEN 0.0 ELSE ((id % 25) + 1) * 10000.0 END AS DOUBLE) AS VL_PATRIM_LIQ",
    )
    res1 = ex01_benchmark_udf_spark43.executar_benchmark_extensoes(
        spark, df_base=df_amostra_bench, rodadas=1
    )
    assert res1["resultados_iguais"] is True
    assert set(res1["medianas_segundos"].keys()) == {
        "nativa_catalyst",
        "arrow_udf",
        "pandas_udf",
        "udf_arrow_padrao_43",
        "udf_pickle_legado",
    }

    res2 = ex02_python_udtf.demonstrar_python_udtf(spark)
    assert res2["linhas_lateral"] == 5
    assert res2["soma_ped01"] == 100.0

    arq_ibge = ex03_python_data_source.CAMINHO_MUNICIPIOS_PADRAO
    if not arq_ibge.exists():
        arq_ibge = tmp_path / "municipios.json"
        arq_ibge.write_text(
            '[{"id": 1400100, "nome": "Boa Vista", "microrregiao": {"mesorregiao": {"UF": {"sigla": "RR"}}}}]',
            encoding="utf-8",
        )
    res3 = ex03_python_data_source.ler_via_data_source(spark, caminho=arq_ibge, uf="RR")
    assert res3["total"] > 0

    res4 = ex04_quebre_udf_e_datasource.demonstrar_falhas_extensao(spark)
    assert res4["tem_eval_python_na_udf"] is True
    assert res4["tem_arrow_eval_com_use_arrow"] is True
    assert res4["tem_eval_python_no_nativo"] is False
    assert "PushedFilters: []" in res4["plano_nativo"]
    assert "EqualTo(uf,sp)" in res4["plano_nativo_igualdade"]
    assert "DATA_SOURCE_RETURN_SCHEMA_MISMATCH" in res4["erro_datasource"]

    sonda = ex01_benchmark_udf_spark43.medir_sonda_custo_fixo(
        spark, df_base=df_amostra_bench, rodadas=1
    )
    assert sonda["linhas_pequena"] == 4
    assert sonda["linhas_grande"] == 5_000

    vet = ex01_benchmark_udf_spark43.medir_vetorizada_vs_escalar(
        spark, df_base=df_amostra_bench, rodadas=1
    )
    assert vet["resultados_iguais"] is True

    df_ia_base = spark.range(0, 2_000).selectExpr(
        "'00.017.024/0001-53' AS cnpj",
        "(id % 30) * 50000000.0 AS pl",
    )
    res5 = ex05_desconfie_da_ia.comparar_ia_udf_vs_nativo(
        spark, df_base=df_ia_base, rodadas=1
    )
    assert res5["resultados_iguais"] is True
    assert "EvalPython" in res5["plano_ia"]
    assert "EvalPython" not in res5["plano_nativo"]


def test_verde_converter_udf_em_nativa(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [("12.345.678/0001-90", 25_000_000.0), ("00.017.024/0001-53", 500_000.0)],
        ["cnpj", "vl_patrimonio"],
    )
    obtido = chamar_exercicio(mod.converter_udf_em_nativa, "🟢 Aquecimento", arq, df_in)
    esperado = spark.createDataFrame(
        [("00017024000153", "PADRAO"), ("12345678000190", "ALTO")],
        schema="cnpj_limpo STRING, faixa_pl STRING NOT NULL",
    )
    assertDataFrameEqual(obtido, esperado)


def test_amarelo_criar_arrow_udf_score(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    udf_fn = chamar_exercicio(mod.criar_arrow_udf_score, "🟡 Aplicação", arq)
    df_in = spark.createDataFrame(
        [(1, 200.0, 100.0), (2, 80.0, 120.0)],
        ["id", "valor_a", "valor_b"],
    )
    obtido = df_in.select("id", udf_fn("valor_a", "valor_b").alias("score")).orderBy("id")
    esperado = spark.createDataFrame([(1, 15.0), (2, 0.0)], schema="id BIGINT, score DOUBLE")
    assertDataFrameEqual(obtido, esperado)


def test_vermelho_registrar_e_executar_extensoes(spark, modulo_alvo, tmp_path: Path) -> None:
    mod, arq = modulo_alvo
    arq_jsonl = tmp_path / "catalogo.jsonl"
    arq_jsonl.write_text('{"id": 2, "categoria": "Livro"}\n{"id": 1, "categoria": "Dados"}\n', encoding="utf-8")
    res = chamar_exercicio(
        mod.registrar_e_executar_extensoes, "🔴 Desafio", arq, spark, arq_jsonl
    )
    esperado_fonte = spark.createDataFrame(
        [(1, "Dados"), (2, "Livro")],
        schema="id INT, categoria STRING",
    )
    esperado_tags = spark.createDataFrame(
        [("delta",), ("python",), ("spark",)],
        schema="tag STRING",
    )
    assertDataFrameEqual(res["df_fonte"], esperado_fonte)
    assertDataFrameEqual(res["df_tags"], esperado_tags)
