"""Helpers de formatacao brasileira para exibicao nas saidas do livro."""


def formatar_reais(valor: float | int) -> str:
    """Formata um numero em reais no padrao brasileiro (ex.: R$ 6.983.921,27)."""
    texto_en = f"{float(valor):,.2f}"
    texto_br = texto_en.replace(",", "X").replace(".", ",").replace("X", ".")
    return f"R$ {texto_br}"
