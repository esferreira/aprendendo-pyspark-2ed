"""Testes automatizados para exemplos e exercicios do Capitulo 16."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap16_pyspark_no_databricks.exemplos import (
    ex01_portabilidade_local_vs_databricks,
    ex03_spark_declarative_pipelines,
    ex04_widgets_parametros_e_jobs,
    ex05_quebre_e_desconfie_da_ia,
)
from capitulos.cap16_pyspark_no_databricks.exemplos._comum_cap16 import gerar_pedidos_cap16

PULAR_SDP_WINDOWS = pytest.mark.skipif(
    sys.platform == "win32" and not os.environ.get("HADOOP_HOME"),
    reason=(
        "Spark Declarative Pipelines com gravacao de warehouse no Windows exige HADOOP_HOME; "
        "execute no Docker do livro: "
        'docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed '
        "uv run --no-sync pytest capitulos/cap16_pyspark_no_databricks/tests -v"
    ),
)


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap16_pyspark_no_databricks",
        "exercicios_cap16",
        "solucoes_cap16",
        usando_gabarito,
    )


def test_cap16_ex01_ex04_ex05(spark) -> None:
    """Valida portabilidade (ex01), parametros CLI/widgets (ex04) e quebras+IA (ex05)."""
    r1 = ex01_portabilidade_local_vs_databricks.demonstrar_portabilidade(spark)
    assert r1["tabela_local"] == "spark_catalog.vendas.resumo_pedidos"
    assert r1["tabela_databricks"] == "empresa_prod.vendas_prata.resumo_pedidos"
    assert r1["caminho_volume_databricks"] == "/Volumes/empresa_prod/vendas_prata/landing/pedidos/lote_01.json"
    assert [l["categoria"] for l in r1["linhas_resumo"]] == ["Eletronicos", "Livros", "Moveis"]

    r4_local = ex04_widgets_parametros_e_jobs.executar_tarefa_parametrizada(
        spark,
        overrides={"ambiente": "local", "uf": "SP"},
    )
    dbutils_fake = SimpleNamespace(
        widgets=SimpleNamespace(get=lambda k: {"ambiente": "databricks", "catalogo": "prod", "esquema": "comercial", "uf": "SP"}[k])
    )
    r4_db = ex04_widgets_parametros_e_jobs.executar_tarefa_parametrizada(spark, dbutils_obj=dbutils_fake)
    assert r4_local["linhas"] == r4_db["linhas"]
    assert r4_db["tabela_destino"] == "prod.comercial.resumo_diario"

    r5 = ex05_quebre_e_desconfie_da_ia.executar_quebras_e_ia(spark)
    assert "NameError" in str(r5["erro_dbutils"])
    assert "ValueError" in str(r5["erro_uc"])
    assert "PySparkNotImplementedError" in str(r5["erro_rdd_connect"])
    assert len(r5["achados_ia"]) == 4


def test_cap16_ex02_spark_connect_subprocess() -> None:
    """Valida Spark Connect isolado em subprocesso para nao colidir com sessao classica do pytest."""
    raiz = Path(__file__).resolve().parents[3]
    proc = subprocess.run(
        [sys.executable, "capitulos/cap16_pyspark_no_databricks/exemplos/ex02_spark_connect_e_limites_serverless.py"],
        cwd=str(raiz),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "Sessao remota (is_remote) : True" in proc.stdout
    assert "PySparkNotImplementedError" in proc.stdout


@PULAR_SDP_WINDOWS
def test_cap16_ex03_declarative_pipelines_docker(spark, tmp_path: Path) -> None:
    """Executa spark-pipelines dry-run e run de verdade no Docker."""
    r3 = ex03_spark_declarative_pipelines.demonstrar_spark_declarative_pipelines(tmp_path / "sdp", spark=spark)
    assert r3["dry_run_valido_rc"] == 0
    assert r3["dry_run_quebrado_rc"] != 0
    assert r3["run_rc"] == 0
    assert r3["linhas_mv"] == [
        {"categoria": "Eletronicos", "qtd_pedidos": 1, "receita_bruta": 400.0},
        {"categoria": "Livros", "qtd_pedidos": 1, "receita_bruta": 100.0},
        {"categoria": "Moveis", "qtd_pedidos": 1, "receita_bruta": 1000.0},
    ]


def test_verde_resolver_destino_ambiente(modulo_alvo, tmp_path: Path) -> None:
    """[VERDE] Verifica resolucao em 3 niveis (UC) e caminho /Volumes vs. local."""
    mod, arq = modulo_alvo
    r_db = chamar_exercicio(
        mod.resolver_destino_ambiente,
        "🟢 Aquecimento",
        arq,
        "databricks",
        "Analytics",
        "Ouro",
        "Arquivos",
        "vendas_uf",
        "sub/arq.json",
        tmp_path,
    )
    assert r_db["tabela"] == "analytics.ouro.vendas_uf"
    assert r_db["caminho"] == "/Volumes/analytics/ouro/arquivos/sub/arq.json"

    with pytest.raises(ValueError):
        chamar_exercicio(
            mod.resolver_destino_ambiente,
            "🟢 Aquecimento",
            arq,
            "databricks",
            "Analytics.Invalido",
            "ouro",
            "arquivos",
            "vendas_uf",
            "sub/arq.json",
            tmp_path,
        )


def test_amarelo_transformacao_portatil_serverless(spark, modulo_alvo) -> None:
    """[AMARELO] Verifica logica pura DataFrame compativel com Spark Connect / Serverless."""
    mod, arq = modulo_alvo
    df = gerar_pedidos_cap16(spark)
    res_df = chamar_exercicio(mod.transformacao_portatil_serverless, "🟡 Aplicação", arq, df, 0.1, "SP")
    linhas = [(r["categoria"], int(r["qtd_pedidos"]), float(r["receita_liquida"])) for r in res_df.collect()]
    assert linhas == [("Eletronicos", 1, 360.0), ("Moveis", 1, 900.0)]


def test_vermelho_auditar_e_parametrizar_job(spark, modulo_alvo) -> None:
    """[VERMELHO] Verifica injecao portatil entre overrides locais e contrato dbutils.widgets."""
    mod, arq = modulo_alvo
    df = gerar_pedidos_cap16(spark)
    dbutils_fake = SimpleNamespace(
        widgets=SimpleNamespace(
            get=lambda k: {"ambiente": "databricks", "catalogo": "corp", "esquema": "prata", "volume": "raw", "uf": "RJ"}[k]
        )
    )
    res = chamar_exercicio(mod.auditar_e_parametrizar_job, "🔴 Desafio", arq, df, None, dbutils_fake)
    assert res["tabela_destino"] == "corp.prata.resumo_job"
    assert res["caminho_entrada"] == "/Volumes/corp/prata/raw/pedidos/entrada.json"
    assert res["resumo_linhas"] == [{"categoria": "Livros", "qtd_pedidos": 2, "receita_liquida": 225.0}]
