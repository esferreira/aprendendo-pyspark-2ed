"""Helpers de gravacao verificada para ambiente local/Docker (execucao em no unico).

Limitacoes importantes:
- O staging em ``/tmp`` combinado com ``shutil.copytree`` pressupoe execucao local
  em no unico (como ``local[*]`` dentro do conteiner Docker do livro).
- Em clusters distribuidos (YARN, Kubernetes, Databricks), cada executor possui
  seu proprio ``/tmp`` isolado — gravar em ``file:///tmp`` faria o driver nao
  enxergar os arquivos gravados em outros nos.
- Caminhos de armazenamento de objetos na nuvem (``s3://``, ``abfss://``, ``gs://``)
  nao sao manipulados via ``pathlib.Path`` nem ``shutil.copytree``. Em producao
  distribuida, substitua esse staging por formato transacional (Delta Lake, Cap. 12)
  e confira contagens/somas distribuídas via Spark (``count()`` e ``sum()``).
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
import shutil
import sys
import uuid

import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession


def contar_linhas_parquet(pasta: Path | str) -> tuple[int, int]:
    """Conta arquivos .parquet e linhas totais usando apenas o rodape PyArrow."""
    raiz = Path(pasta)
    arquivos = sorted(p for p in raiz.rglob("*.parquet") if p.is_file())
    linhas = sum(pq.ParquetFile(a).metadata.num_rows for a in arquivos)
    return len(arquivos), linhas


def verificar_contagem_linhas(esperado: int, obtido: int, contexto: str) -> None:
    """Lanca RuntimeError em voz alta se a contagem apos gravacao divergir."""
    if obtido != esperado:
        raise RuntimeError(
            f"[INTEGRIDADE] {contexto}: esperado {esperado} linhas, encontrado {obtido}."
        )


def _deve_usar_staging_tmp(destino: Path, usar_staging_tmp: bool | None) -> bool:
    if usar_staging_tmp is not None:
        return usar_staging_tmp
    if sys.platform == "win32":
        return False
    return not str(destino.resolve()).startswith("/tmp")


def gravar_com_staging_e_verificacao(
    pasta_destino: Path | str,
    fn_gravar: Callable[[Path], None],
    fn_contar_linhas: Callable[[Path], int],
    linhas_esperadas: int,
    *,
    substituir: bool = True,
    usar_staging_tmp: bool | None = None,
    contexto: str = "gravacao",
) -> int:
    """Executa gravacao local com staging em /tmp no Linux e reconfere contagem no destino.

    Restrito a caminhos locais do sistema de arquivos em no unico (nao suporta
    ``/tmp`` entre executores de cluster nem URIs de nuvem ``s3://``/``abfss://``).
    """
    destino = Path(pasta_destino)
    em_staging = substituir and _deve_usar_staging_tmp(destino, usar_staging_tmp)

    if em_staging:
        staging = Path(f"/tmp/pyspark_staging_{uuid.uuid4().hex}")
        try:
            fn_gravar(staging)
            linhas_staging = fn_contar_linhas(staging)
            verificar_contagem_linhas(linhas_esperadas, linhas_staging, f"{contexto} (staging /tmp)")

            if destino.exists():
                shutil.rmtree(destino)
            destino.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(staging, destino)

            linhas_destino = fn_contar_linhas(destino)
            verificar_contagem_linhas(linhas_esperadas, linhas_destino, f"{contexto} (destino final)")
            return linhas_destino
        finally:
            shutil.rmtree(staging, ignore_errors=True)

    fn_gravar(destino)
    linhas_destino = fn_contar_linhas(destino)
    verificar_contagem_linhas(linhas_esperadas, linhas_destino, f"{contexto} (destino direto)")
    return linhas_destino


def gravar_parquet_verificado(
    df: DataFrame,
    pasta_destino: Path | str,
    linhas_esperadas: int,
    *,
    modo: str = "overwrite",
    compressao: str = "snappy",
    partition_by: str | list[str] | None = None,
    opcoes: dict[str, str | int] | None = None,
    usar_staging_tmp: bool | None = None,
    spark_validacao: SparkSession | None = None,
    contexto: str = "parquet",
) -> tuple[int, int]:
    """Grava Parquet (com staging /tmp automatico em mounts no Docker) e confere linhas.

    Retorna `(qtd_arquivos_parquet, linhas_confirmadas)`.
    """
    destino = Path(pasta_destino)

    def _escrever(alvo: Path) -> None:
        writer = df.write.mode(modo).option("compression", compressao)
        for chave, valor in (opcoes or {}).items():
            writer = writer.option(chave, valor)
        if partition_by:
            cols = [partition_by] if isinstance(partition_by, str) else list(partition_by)
            writer = writer.partitionBy(*cols)
        writer.parquet(str(alvo))

    def _contar(alvo: Path) -> int:
        _, linhas = contar_linhas_parquet(alvo)
        if linhas == 0 and linhas_esperadas > 0 and spark_validacao is not None:
            return spark_validacao.read.parquet(str(alvo)).count()
        return linhas

    linhas_ok = gravar_com_staging_e_verificacao(
        destino,
        _escrever,
        _contar,
        linhas_esperadas,
        substituir=(modo == "overwrite"),
        usar_staging_tmp=usar_staging_tmp,
        contexto=contexto,
    )
    arqs, _ = contar_linhas_parquet(destino)
    return arqs, linhas_ok
