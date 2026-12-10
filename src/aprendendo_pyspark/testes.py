"""Helpers publicos para os testes dos exercicios do livro."""

from __future__ import annotations

import importlib
from typing import Any, Callable

import pytest


def carregar_alvo_exercicio(
    pacote_capitulo: str,
    nome_exercicio: str,
    nome_solucao: str,
    usando_gabarito: bool,
) -> tuple[Any, str]:
    """Importa o modulo de `exercicios/` (padrao) ou `solucoes/` (`--gabarito`)."""
    if usando_gabarito:
        modulo = importlib.import_module(f"{pacote_capitulo}.solucoes.{nome_solucao}")
        arquivo_rel = f"{pacote_capitulo.replace('.', '/')}/solucoes/{nome_solucao}.py"
    else:
        modulo = importlib.import_module(f"{pacote_capitulo}.exercicios.{nome_exercicio}")
        arquivo_rel = f"{pacote_capitulo.replace('.', '/')}/exercicios/{nome_exercicio}.py"
    return modulo, arquivo_rel


def chamar_exercicio(
    func: Callable[..., Any],
    rotulo_nivel: str,
    arquivo_rel: str,
    *args: Any,
    **kwargs: Any,
) -> Any:
    """Executa uma funcao de exercicio e traduz NotImplementedError em aviso claro."""
    pendente = False
    try:
        return func(*args, **kwargs)
    except NotImplementedError:
        pendente = True

    if pendente:
        # Usa apenas caracteres ASCII no pytest.fail para evitar sequencias escapadas
        # (\xe7, \U0001f7e2) em terminais Windows redirecionados ou sem UTF-8.
        nivel_limpo = (
            rotulo_nivel.replace("🟢", "[VERDE]")
            .replace("🟡", "[AMARELO]")
            .replace("🔴", "[VERMELHO]")
            .replace("ç", "c")
            .replace("ã", "a")
            .replace("á", "a")
            .replace("é", "e")
            .replace("í", "i")
            .replace("ó", "o")
            .replace("ú", "u")
        )
        pytest.fail(
            f"Exercicio {nivel_limpo} ainda nao resolvido: "
            f"edite `{arquivo_rel}` e rode `uv run pytest` novamente.",
            pytrace=False,
        )
