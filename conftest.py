"""Configuracao global de testes: valida exercicios do leitor por padrao
e reserva `--gabarito` (ou USAR_GABARITO=1) para validar as solucoes no CI.
"""

from __future__ import annotations

import os

import pytest
from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--gabarito",
        action="store_true",
        default=False,
        help="Executa os testes contra `solucoes/` em vez de `exercicios/`.",
    )


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Sessao Spark unica compartilhada por toda a suite de testes."""
    sessao = criar_sessao("pytest_aprendendo_pyspark", master="local[2]", particoes_shuffle=4)
    yield sessao
    sessao.stop()


@pytest.fixture(scope="session")
def usando_gabarito(request: pytest.FixtureRequest) -> bool:
    if request.config.getoption("--gabarito"):
        return True
    return os.environ.get("USAR_GABARITO", "").strip().lower() in ("1", "true", "sim", "yes")
