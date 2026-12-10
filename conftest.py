"""Configuracao global de testes: valida exercicios do leitor por padrao
e reserva `--gabarito` (ou USAR_GABARITO=1) para validar as solucoes no CI.
"""

from __future__ import annotations

import os

import pytest


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--gabarito",
        action="store_true",
        default=False,
        help="Executa os testes contra `solucoes/` em vez de `exercicios/`.",
    )


@pytest.fixture(scope="session")
def usando_gabarito(request: pytest.FixtureRequest) -> bool:
    if request.config.getoption("--gabarito"):
        return True
    return os.environ.get("USAR_GABARITO", "").strip().lower() in ("1", "true", "sim", "yes")
