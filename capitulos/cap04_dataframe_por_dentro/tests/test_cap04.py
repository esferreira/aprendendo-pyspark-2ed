"""Testes automatizados para exemplos e exercicios do Capitulo 4."""

from pathlib import Path
import shutil
import tempfile
import pytest
from pyspark.sql import SparkSession, types as T
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

from aprendendo_pyspark.sessao import criar_sessao
from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap04_dataframe_por_dentro.exemplos import (
    ex02_inferir_vs_declarar_schema,
    ex03_nulos_e_imutabilidade,
    ex04_quebre_modo_leitura,
    ex05_desconfie_da_ia,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    sessao = criar_sessao("pytest_cap04", master="local[2]", particoes_shuffle=4)
    yield sessao
    sessao.stop()


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap04_dataframe_por_dentro",
        "exercicios_cap04",
        "solucoes_cap04",
        usando_gabarito,
    )


def test_cap04_exemplos(spark) -> None:
    res2 = ex02_inferir_vs_declarar_schema.demonstrar_schema_e_zeros(spark)
    assert res2["ceps_inferido"] == [1310100, 4538132, 20040002]
    assert res2["linhas_explicito"][0][1] == "01310100"

    res3 = ex03_nulos_e_imutabilidade.demonstrar_nulos_e_imutabilidade(spark)
    assert "categoria_limpa" not in res3["colunas_original"]
    assert "categoria_limpa" in res3["colunas_limpo"]

    res4 = ex04_quebre_modo_leitura.demonstrar_modos_leitura(spark)
    assert len(res4["dropmalformed"]) == 2
    assert len(res4["failfast_erro"]) > 0

    res5 = ex05_desconfie_da_ia.comparar_ia_vs_corrigido(spark)
    assert res5["media_ia"] == 100.0
    assert res5["media_ok"] == 150.0


def test_verde_ler_pedidos_com_schema(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    caminho = Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
    df = chamar_exercicio(mod.ler_pedidos_com_schema, "🟢 Aquecimento", arq, spark, caminho)
    esperado_schema = T.StructType(
        [
            T.StructField("id_pedido", T.StringType(), True),
            T.StructField("data_pedido", T.DateType(), True),
            T.StructField("id_cliente", T.StringType(), True),
            T.StructField("regiao", T.StringType(), True),
            T.StructField("categoria", T.StringType(), True),
            T.StructField("quantidade", T.IntegerType(), True),
            T.StructField("preco_unitario", T.DoubleType(), True),
            T.StructField("status", T.StringType(), True),
        ]
    )
    assertSchemaEqual(df.schema, esperado_schema)
    assert df.count() == 15_000


def test_amarelo_limpar_ceps_e_valores(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [("1310100", "", 10.0), ("04538132", "N/A", None), ("20040002", "Livros", 50.0)],
        schema="cep STRING, categoria STRING, valor DOUBLE",
    )
    obtido = chamar_exercicio(mod.limpar_ceps_e_valores, "🟡 Aplicação", arq, df_in)
    esperado = spark.createDataFrame(
        [
            ("01310100", "Nao informado", 10.0),
            ("04538132", "Nao informado", None),
            ("20040002", "Livros", 50.0),
        ],
        schema="cep STRING, categoria STRING NOT NULL, valor DOUBLE",
    )
    assertDataFrameEqual(obtido, esperado)


def test_vermelho_separar_validos_e_corrompidos(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    pasta = Path(tempfile.mkdtemp(prefix="cap04_test_"))
    arq_csv = pasta / "amostra.csv"
    arq_csv.write_text("id;qtd\nA1;10\nA2;erro\nA3;25\n", encoding="utf-8")
    esquema = T.StructType(
        [
            T.StructField("id", T.StringType(), True),
            T.StructField("qtd", T.IntegerType(), True),
            T.StructField("_corrupt_record", T.StringType(), True),
        ]
    )
    try:
        res = chamar_exercicio(
            mod.separar_validos_e_corrompidos, "🔴 Desafio", arq, spark, arq_csv, esquema
        )
        assert res["qtd_validos"] == 2
        assert res["qtd_corrompidos"] == 1
    finally:
        shutil.rmtree(pasta, ignore_errors=True)
