"""Testes automatizados para exemplos e exercicios do Capitulo 9."""

from pathlib import Path
import pytest
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap09_dados_semiestruturados.exemplos import (
    ex01_json_aninhado_ibge,
    ex02_arrays_explode_e_hof,
    ex03_timestamps_e_fusos,
    ex04_variant_vs_struct_spark4,
    ex05_quebre_e_desconfie_ia,
)


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap09_dados_semiestruturados",
        "exercicios_cap09",
        "solucoes_cap09",
        usando_gabarito,
    )


def test_cap09_exemplos(spark, tmp_path: Path) -> None:
    if ex01_json_aninhado_ibge.CAMINHO_MUNICIPIOS_PADRAO.exists():
        res1 = ex01_json_aninhado_ibge.ler_municipios_ibge(spark)
        assert "_corrupt_record" in res1["colunas_indentado_sem_multiline"]
        assert res1["total_municipios"] >= 5500
        assert res1["top_ufs"][0][0] == "MG"
    else:
        amostra = tmp_path / "municipios.json"
        amostra.write_text(
            '[\n  {"id": 1100015, "nome": "Alta Floresta D\'Oeste", '
            '"microrregiao": {"id": 1, "nome": "Cacoal", "mesorregiao": {"id": 1, "nome": "Leste", "UF": {"id": 11, "sigla": "RO", "nome": "Rondonia", "regiao": {"id": 1, "sigla": "N", "nome": "Norte"}}}}, '
            '"regiao-imediata": {"id": 1, "nome": "Cacoal", "regiao-intermediaria": {"id": 1, "nome": "Ji-Parana"}}}\n]',
            encoding="utf-8",
        )
        res1 = ex01_json_aninhado_ibge.ler_municipios_ibge(spark, amostra)
        assert "_corrupt_record" in res1["colunas_indentado_sem_multiline"]
        assert res1["total_municipios"] == 1

    res2 = ex02_arrays_explode_e_hof.explorar_arrays_e_hof(spark)
    assert res2["linhas_entrada"] == 4
    assert res2["linhas_explode"] == 3
    assert res2["linhas_explode_outer"] == 5
    assert res2["totais_aggregate"] == {"P1": 3580.0, "P2": 1200.0, "P3": 0.0, "P4": 0.0}

    res3 = ex03_timestamps_e_fusos.comparar_timestamps_e_fusos(spark)
    assert res3["utc"]["dia_utc"] == "2026-11-16"
    assert res3["sao_paulo"]["dia_sp"] == "2026-11-15"
    assert res3["sao_paulo"]["fmt_ntz_sp"] == "2026-11-15 22:30:00"

    res4 = ex04_variant_vs_struct_spark4.comparar_variant_e_struct(spark)
    assert res4["linhas"]["E1"]["valor_pago"] == 150.5
    assert res4["linhas"]["E2"]["parcelas"] == 3
    assert res4["linhas"]["E3"]["primeira_tag"] == "parcial"
    assert res4["linhas"]["E4"]["json_valido"] is False

    res5 = ex05_quebre_e_desconfie_ia.demonstrar_armadilhas_semiestruturados(spark)
    assert "MALFORMED" in res5["erro_parse_estrito"] or "INVALID" in res5["erro_parse_estrito"] or res5["erro_parse_estrito"] != ""
    assert res5["linhas"]["W1"]["valor_ia_regex"] == 10.0
    assert res5["linhas"]["W1"]["valor_correto_variant"] == 199.9
    assert res5["linhas"]["W3"]["valor_correto_variant"] is None


def test_verde_achatar_municipios_ibge(spark, modulo_alvo, tmp_path: Path) -> None:
    mod, arq = modulo_alvo
    arq_json = tmp_path / "ibge_amostra.jsonl"
    arq_json.write_text(
        '{"id": 3550308, "nome": "Sao Paulo", "microrregiao": {"nome": "Sao Paulo", "mesorregiao": {"UF": {"sigla": "SP"}}}, "regiao-imediata": {"regiao-intermediaria": {"nome": "Sao Paulo"}}}\n'
        '{"id": 1100015, "nome": "Alta Floresta", "microrregiao": {"nome": "Cacoal", "mesorregiao": {"UF": {"sigla": "RO"}}}, "regiao-imediata": {"regiao-intermediaria": {"nome": "Ji-Parana"}}}\n',
        encoding="utf-8",
    )
    df_in = spark.read.json(str(arq_json))
    obtido = chamar_exercicio(mod.achatar_municipios_ibge, "🟢 Aquecimento", arq, df_in)
    esperado = spark.createDataFrame(
        [
            (1100015, "Alta Floresta", "Cacoal", "RO", "Ji-Parana"),
            (3550308, "Sao Paulo", "Sao Paulo", "SP", "Sao Paulo"),
        ],
        schema="id_municipio BIGINT, municipio STRING, microrregiao STRING, uf STRING, regiao_intermediaria STRING",
    )
    assertDataFrameEqual(obtido, esperado)


def test_amarelo_calcular_totais_com_hof(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [
            ("P1", [("Eletronicos", 250.0, 2), ("Cabos", 30.0, 1)]),
            ("P2", []),
            ("P3", None),
        ],
        schema="id_pedido STRING, itens ARRAY<STRUCT<categoria: STRING, preco: DOUBLE, qtd: INT>>",
    )
    obtido = chamar_exercicio(mod.calcular_totais_com_hof, "🟡 Aplicação", arq, df_in)
    esperado = spark.createDataFrame(
        [("P1", 530.0, 1), ("P2", 0.0, 0), ("P3", 0.0, 0)],
        schema="id_pedido STRING, total_bruto DOUBLE NOT NULL, qtd_itens_caros INT NOT NULL",
    )
    assertDataFrameEqual(obtido, esperado)


def test_vermelho_auditar_webhooks_variant(spark, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [
            ("E1", '{"tipo": "compra", "pagamento": {"valor": 120.50}}'),
            ("E2", '{"tipo": "assinatura", "pagamento": {"valor": "49.90"}}'),
            ("E3", "{invalido"),
        ],
        ["id_evento", "payload_json"],
    )
    obtido = chamar_exercicio(mod.auditar_webhooks_variant, "🔴 Desafio", arq, df_in)
    esperado = spark.createDataFrame(
        [
            ("E1", True, "compra", 120.5),
            ("E2", True, "assinatura", 49.9),
            ("E3", False, None, None),
        ],
        schema="id_evento STRING, json_valido BOOLEAN NOT NULL, tipo_evento STRING, valor_pago DOUBLE",
    )
    assertDataFrameEqual(obtido, esperado)
