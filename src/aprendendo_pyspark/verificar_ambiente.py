"""Verificador completo do laboratorio local (use no Capitulo 2).

Uso dentro de repositorio/:
    uv run python -m aprendendo_pyspark.verificar_ambiente
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys

import pyspark
from pyspark.sql import SparkSession


def _checar_java() -> tuple[bool, str]:
    java_exe = shutil.which("java")
    if not java_exe:
        return False, "Executavel 'java' nao encontrado no PATH."
    proc = subprocess.run([java_exe, "-version"], capture_output=True, text=True)
    saida = (proc.stderr or proc.stdout).strip().splitlines()
    primeira = saida[0] if saida else "desconhecida"
    return proc.returncode == 0, primeira


def verificar() -> int:
    """Executa verificacoes de Python, Java, PySpark e sessao Spark local."""
    print("=== Verificacao do Laboratorio — Aprendendo PySpark (2a Edicao) ===")
    print(f"Python:   {sys.version.split()[0]} ({sys.executable})")
    print(f"JAVA_HOME:{' ' + os.environ.get('JAVA_HOME', '(nao definida)')}")

    java_ok, java_info = _checar_java()
    print(f"Java:     {'OK -> ' + java_info if java_ok else 'FALHOU -> ' + java_info}")
    print(f"PySpark:  {pyspark.__version__}")

    if not java_ok:
        print("\n[ACAO NECESSARIA] Java 21 (Eclipse Temurin) nao encontrado no PATH.")
        print("  - Windows: baixe o instalador .msi do Temurin 21, marque 'Set JAVA_HOME variable' e 'Add to PATH',")
        print("    reabra o PowerShell e confirme com `java -version`.")
        print("  - macOS / Linux: instale o JDK 21 (ex.: `brew install --cask temurin@21` ou `temurin-21-jdk`).")
        return 1

    print("\nTestando criacao de SparkSession local...")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName("verificar_ambiente")
        .master("local[2]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = spark.createDataFrame([("Brasil", 1), ("Spark", 2)], ["item", "ordem"])
        total = df.count()
        print(f"SparkSession OK! versao={spark.version} | linhas_teste={total}")
    finally:
        spark.stop()

    print("\nTudo pronto para estudar os capitulos locais do livro.")
    return 0


if __name__ == "__main__":
    raise SystemExit(verificar())
