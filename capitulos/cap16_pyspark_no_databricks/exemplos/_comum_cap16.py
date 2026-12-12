"""Helpers compartilhados para portabilidade local <-> Databricks e governanca no Cap. 16."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType

SCHEMA_PEDIDOS_CAP16 = StructType(
    [
        StructField("id_pedido", StringType(), False),
        StructField("uf", StringType(), False),
        StructField("categoria", StringType(), False),
        StructField("valor", DoubleType(), False),
        StructField("pago", BooleanType(), False),
    ]
)

_CARACTERES_PROIBIDOS_UC = re.compile(r"[\s./\x00-\x1f\x7f]")


def validar_identificador_uc(nome: str) -> str:
    """Valida regras oficiais de nomes do Unity Catalog (minusculas, <=255, sem espacos/./barra)."""
    if not nome or len(nome) > 255:
        raise ValueError(f"Identificador Unity Catalog invalido (tamanho {len(nome)}): {nome!r}")
    if nome != nome.lower():
        raise ValueError(f"Unity Catalog exige letras minusculas (recebido {nome!r}).")
    if _CARACTERES_PROIBIDOS_UC.search(nome):
        raise ValueError(
            f"Unity Catalog proibe espacos, pontos, barras ou controle em {nome!r}."
        )
    return nome


@dataclass(frozen=True)
class ConfigAmbiente:
    """Descreve caminhos e namespaces portateis entre execucao local e Databricks."""

    ambiente: str = "local"
    catalogo: str = "spark_catalog"
    esquema: str = "vendas"
    volume: str = "arquivos_brutos"
    pasta_local: Path = RAIZ_REPO / "saidas" / "cap16" / "dados"

    def nome_tabela(self, tabela: str) -> str:
        """Retorna identificador completo em tres niveis (`catalogo.esquema.tabela`)."""
        c = validar_identificador_uc(self.catalogo)
        e = validar_identificador_uc(self.esquema)
        t = validar_identificador_uc(tabela)
        return f"{c}.{e}.{t}"

    def caminho_arquivo(self, subcaminho: str) -> str:
        """Resolve caminho em Volume Unity Catalog (Databricks) ou pasta local."""
        limpo = subcaminho.lstrip("/\\")
        if self.ambiente == "databricks":
            c = validar_identificador_uc(self.catalogo)
            e = validar_identificador_uc(self.esquema)
            v = validar_identificador_uc(self.volume)
            return f"/Volumes/{c}/{e}/{v}/{limpo}"
        return str((self.pasta_local / limpo).resolve())


def gerar_pedidos_cap16(spark: SparkSession) -> DataFrame:
    """Cria DataFrame sintetico deterministico compativel com Spark classico e Connect."""
    registros = [
        ("D-101", "SP", "Eletronicos", 400.0, True),
        ("D-102", "RJ", "Livros", 100.0, True),
        ("D-103", "SP", "Livros", 200.0, False),
        ("D-104", "MG", "Eletronicos", 600.0, True),
        ("D-105", "SP", "Moveis", 1000.0, True),
        ("D-106", "RJ", "Livros", 150.0, True),
    ]
    return spark.createDataFrame(registros, schema=SCHEMA_PEDIDOS_CAP16)


def enriquecer_e_resumir_pedidos(
    df: DataFrame,
    taxa_imposto: float = 0.1,
) -> DataFrame:
    """Logica pura portatil: filtra pagos, calcula valor liquido e agrega por categoria."""
    return (
        df.filter(F.col("pago") == F.lit(True))
        .withColumn("valor_liquido", F.round(F.col("valor") * F.lit(1.0 - taxa_imposto), 2))
        .groupBy("categoria")
        .agg(
            F.count("*").alias("qtd_pedidos"),
            F.round(F.sum("valor_liquido"), 2).alias("receita_liquida"),
        )
        .orderBy("categoria")
    )
