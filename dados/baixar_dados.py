"""Baixa conjuntos de dados abertos brasileiros com verificacao de tamanho e SHA-256.

Os arquivos baixados ficam em `dados/abertos/` (ignorada pelo git em `.gitignore`).
Este repositorio NAO redistribui os arquivos da CVM: este script apenas baixa
diretamente da fonte oficial.

Licenca oficial dos dados da CVM (Informe Diario e Cadastro de Fundos):
Licenca Aberta para Bases de Dados (ODbL) do Open Data Commons
(https://opendatacommons.org/licenses/odbl/). Caso voce publique uma base derivada,
aplicam-se as obrigacoes de atribuicao e compartilhamento pela mesma licenca (share-alike).
Consulte `dados/CATALOGO.md` para detalhes completos de fonte e atribuicao.

Uso:
    uv run python dados/baixar_dados.py
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from pathlib import Path
import urllib.request
import zipfile

PASTA_RAIZ_ABERTOS = Path(__file__).resolve().parent / "abertos"
PASTA_ABERTOS = PASTA_RAIZ_ABERTOS / "cvm_fundos"


@dataclass(frozen=True)
class ArquivoDataset:
    nome: str
    url: str
    tamanho_esperado: int | None = None
    sha256_esperado: str | None = None
    extrair_zip: bool = True
    subpasta: str = "cvm_fundos"
    falhar_se_divergir: bool = True


CONJUNTOS: list[ArquivoDataset] = [
    ArquivoDataset(
        nome="inf_diario_fi_202609.zip",
        url="https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_202609.zip",
        tamanho_esperado=11_638_951,
        sha256_esperado="767baab2c7d11af44c959da984bcef0a33298a0f0b6af1e3f861a0f123ebc7bf",
        extrair_zip=True,
    ),
    ArquivoDataset(
        nome="inf_diario_fi_202610.zip",
        url="https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_202610.zip",
        tamanho_esperado=11_794_653,
        sha256_esperado="947b7fd72e24a96c3dded4bd29ad83236ce5ac3592a3a9c58611f72720143c83",
        extrair_zip=True,
    ),
    ArquivoDataset(
        nome="inf_diario_fi_202611.zip",
        url="https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_202611.zip",
        tamanho_esperado=10_636_502,
        sha256_esperado="bce6b2464a62a13cdac0a6e57b68d80b3ada0efd0579d55c2b4685e2c3a48676",
        extrair_zip=True,
    ),
    ArquivoDataset(
        nome="cad_fi.csv",
        url="https://dados.cvm.gov.br/dados/FI/CAD/DADOS/cad_fi.csv",
        tamanho_esperado=None,
        sha256_esperado=None,
        extrair_zip=False,
    ),
    ArquivoDataset(
        nome="registro_fundo_classe.zip",
        url="https://dados.cvm.gov.br/dados/FI/CAD/DADOS/registro_fundo_classe.zip",
        tamanho_esperado=None,
        sha256_esperado=None,
        extrair_zip=True,
    ),
    ArquivoDataset(
        nome="municipios.json",
        url="https://servicodados.ibge.gov.br/api/v1/localidades/municipios",
        tamanho_esperado=None,
        sha256_esperado="cf005d0277172793bc3c3409a926aeae307dff6a3468d75c7edf8ffb7b49cf7a",
        extrair_zip=False,
        subpasta="ibge_localidades",
        falhar_se_divergir=False,
    ),
]


def calcular_sha256(caminho: Path) -> str:
    h = hashlib.sha256()
    with caminho.open("rb") as f:
        for bloco in iter(lambda: f.read(1024 * 1024), b""):
            h.update(bloco)
    return h.hexdigest()


def baixar_arquivo(item: ArquivoDataset, destino_dir: Path) -> Path:
    destino_dir.mkdir(parents=True, exist_ok=True)
    destino = destino_dir / item.nome

    if destino.exists() and destino.stat().st_size > 0:
        digest_local = calcular_sha256(destino)
        if item.sha256_esperado is None or digest_local == item.sha256_esperado:
            print(f"[OK cache] {item.nome} ({destino.stat().st_size:,} bytes)")
            if item.extrair_zip and destino.suffix.lower() == ".zip":
                with zipfile.ZipFile(destino, "r") as zf:
                    for membro in zf.namelist():
                        if not (destino_dir / membro).exists():
                            zf.extract(membro, destino_dir)
                            print(f"  -> extraido: {membro}")
            return destino
        if not item.falhar_se_divergir:
            print(
                f"[AVISO cache] {item.nome}: o IBGE atualizou a base em relacao ao checksum "
                f"de referencia; seus totais podem diferir ligeiramente dos impressos no livro."
            )
            return destino

    print(f"[Baixando] {item.url}")
    req = urllib.request.Request(item.url, headers={"User-Agent": "aprendendo-pyspark-2ed/1.0"})
    with urllib.request.urlopen(req, timeout=120) as resp, destino.open("wb") as out:
        while True:
            bloco = resp.read(1024 * 256)
            if not bloco:
                break
            out.write(bloco)

    tamanho = destino.stat().st_size
    digest = calcular_sha256(destino)

    if tamanho == 0:
        raise RuntimeError(f"Arquivo vazio baixado para {item.nome}")
    if item.tamanho_esperado is not None and tamanho != item.tamanho_esperado:
        raise RuntimeError(
            f"Tamanho inesperado para {item.nome}: {tamanho} != {item.tamanho_esperado}"
        )
    if item.sha256_esperado is not None and digest != item.sha256_esperado:
        if item.falhar_se_divergir:
            raise RuntimeError(
                f"Checksum SHA-256 invalido para {item.nome}: {digest} != {item.sha256_esperado}"
            )
        print(
            f"  [AVISO] A API do IBGE atualizou {item.nome} (sha256={digest}); "
            "os totais podem diferir ligeiramente dos impressos no livro."
        )

    print(f"  -> salvo ({tamanho:,} bytes) | sha256={digest}")
    if item.extrair_zip and destino.suffix.lower() == ".zip":
        with zipfile.ZipFile(destino, "r") as zf:
            zf.extractall(destino_dir)
            print(f"  -> extraido(s): {', '.join(zf.namelist())}")
    return destino


def main() -> None:
    print(f"Pasta base de destino: {PASTA_RAIZ_ABERTOS}\n")
    for item in CONJUNTOS:
        baixar_arquivo(item, PASTA_RAIZ_ABERTOS / item.subpasta)
    total_dados = sum(
        p.stat().st_size
        for extensao in ("*.csv", "*.json")
        for p in PASTA_RAIZ_ABERTOS.rglob(extensao)
    )
    print(
        f"\nConcluido! Total em CSVs e JSONs prontos para leitura: "
        f"{total_dados / (1024 * 1024):.1f} MB"
    )


if __name__ == "__main__":
    main()
