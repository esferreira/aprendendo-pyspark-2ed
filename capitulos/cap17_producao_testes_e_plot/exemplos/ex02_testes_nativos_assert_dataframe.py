"""Exemplo 2 do Cap. 17: Validacao oficial com assertSchemaEqual e assertDataFrameEqual."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap17_producao_testes_e_plot.exemplos._pipeline_producao import (
    ConfigPipeline,
    gerar_eventos_producao,
)
from capitulos.cap17_producao_testes_e_plot.exemplos.ex01_separacao_transformacoes_puras import (
    executar_pipeline_puro,
)


def demonstrar_assertivas_nativas(spark: SparkSession) -> dict[str, object]:
    """Valida contrato de schema, ordem independente de linhas e diagnostico de erro."""
    df_atual = executar_pipeline_puro(
        gerar_eventos_producao(spark),
        ConfigPipeline(ambiente="dev", taxa_imposto=0.10, valor_minimo=0.0),
    )

    schema_esperado = StructType(
        [
            StructField("categoria", StringType(), False),
            StructField("qtd_pedidos", LongType(), False),
            StructField("receita_liquida", DoubleType(), True),
        ]
    )
    assertSchemaEqual(df_atual.schema, schema_esperado, ignoreNullable=True)

    # Ordem propositalmente invertida para provar checkRowOrder=False (padrao do Spark)
    df_esperado = spark.createDataFrame(
        [
            ("Moveis", 2, 1125.0),
            ("Livros", 2, 180.0),
            ("Eletronicos", 2, 454.5),
        ],
        schema=schema_esperado,
    )
    assertDataFrameEqual(df_atual, df_esperado, checkRowOrder=False, rtol=1e-5)

    # Captura diff legivel quando valor diverge alem da tolerancia
    df_divergente = spark.createDataFrame(
        [
            ("Eletronicos", 2, 454.5),
            ("Livros", 2, 180.0),
            ("Moveis", 2, 999.0),
        ],
        schema=schema_esperado,
    )
    diff_capturado = ""
    try:
        assertDataFrameEqual(df_atual, df_divergente, checkRowOrder=False, rtol=1e-5)
    except Exception as exc:
        diff_capturado = f"{type(exc).__name__}: {str(exc).strip()}"

    return {
        "schema_aprovado": True,
        "dataframe_aprovado": True,
        "diff_capturado": diff_capturado,
    }


def main() -> None:
    spark = criar_sessao("cap17_ex02_assertivas", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_assertivas_nativas(spark)
        print(f"assertSchemaEqual (ignoreNullable=True) : {res['schema_aprovado']}")
        print(f"assertDataFrameEqual (checkRowOrder=False): {res['dataframe_aprovado']}")
        print("Diff capturado em caso de divergencia numerica:")
        for linha in str(res["diff_capturado"]).splitlines()[:6]:
            print(f"  {linha}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
