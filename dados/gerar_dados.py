"""Gerador deterministico de dados sinteticos para os exemplos e exercicios.

Todos os registros sao 100% sinteticos (semente fixa 42), sem dados pessoais
reais, sob licenca MIT do repositorio.
"""

from __future__ import annotations

import csv
import datetime as dt
import random
from pathlib import Path

SEMENTE_PADRAO = 42
TOTAL_LINHAS_PADRAO = 15_000
CAMINHO_CSV_PADRAO = Path(__file__).resolve().parent / "pedidos_varejo.csv"

# Distribuicao desigual proposital entre regioes para ilustrar particoes e skew.
REGIOES_PESOS = [
    ("Sudeste", 0.48),
    ("Sul", 0.20),
    ("Nordeste", 0.18),
    ("Centro-Oeste", 0.09),
    ("Norte", 0.05),
]

CATEGORIAS = ["Eletronicos", "Casa", "Livros", "Esporte", "Vestuario", None]
PESOS_CATEGORIAS = [0.24, 0.20, 0.18, 0.16, 0.20, 0.02]

FAIXA_PRECO = {
    "Eletronicos": (120.0, 2800.0),
    "Casa": (45.0, 950.0),
    "Livros": (28.0, 180.0),
    "Esporte": (55.0, 720.0),
    "Vestuario": (39.0, 460.0),
    None: (30.0, 200.0),
}

STATUS_LISTA = ["entregue", "processando", "cancelado", "devolvido"]
PESOS_STATUS = [0.74, 0.14, 0.08, 0.04]


def gerar_pedidos_csv(
    caminho_saida: Path = CAMINHO_CSV_PADRAO,
    total_linhas: int = TOTAL_LINHAS_PADRAO,
    semente: int = SEMENTE_PADRAO,
) -> Path:
    """Gera o arquivo CSV sintetico de pedidos de varejo com semente fixa."""
    rng = random.Random(semente)
    regioes = [nome for nome, _ in REGIOES_PESOS]
    pesos_regioes = [peso for _, peso in REGIOES_PESOS]
    data_inicial = dt.date(2026, 1, 1)

    caminho_saida.parent.mkdir(parents=True, exist_ok=True)
    with caminho_saida.open("w", newline="", encoding="utf-8") as arq:
        escritor = csv.writer(arq)
        escritor.writerow(
            [
                "id_pedido",
                "data_pedido",
                "id_cliente",
                "regiao",
                "categoria",
                "quantidade",
                "preco_unitario",
                "status",
            ]
        )
        for indice in range(1, total_linhas + 1):
            regiao = rng.choices(regioes, weights=pesos_regioes, k=1)[0]
            categoria = rng.choices(CATEGORIAS, weights=PESOS_CATEGORIAS, k=1)[0]
            minimo, maximo = FAIXA_PRECO[categoria]
            preco = round(rng.uniform(minimo, maximo), 2)
            quantidade = rng.choices([1, 2, 3, 4, 5, 8], weights=[0.42, 0.26, 0.15, 0.09, 0.05, 0.03], k=1)[0]
            status = rng.choices(STATUS_LISTA, weights=PESOS_STATUS, k=1)[0]
            data_pedido = (data_inicial + dt.timedelta(days=rng.randint(0, 330))).isoformat()
            id_cliente = f"CLI-{rng.randint(1, 2500):05d}"

            escritor.writerow(
                [
                    f"PED-{indice:06d}",
                    data_pedido,
                    id_cliente,
                    regiao,
                    "" if categoria is None else categoria,
                    quantidade,
                    f"{preco:.2f}",
                    status,
                ]
            )
    return caminho_saida


if __name__ == "__main__":
    destino = gerar_pedidos_csv()
    print(f"Arquivo gerado com sucesso: {destino}")
