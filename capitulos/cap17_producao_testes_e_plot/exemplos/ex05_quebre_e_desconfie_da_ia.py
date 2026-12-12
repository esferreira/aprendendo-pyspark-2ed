"""Exemplo 5 do Cap. 17: Quebre de proposito (schema/ordem/backend) + Desconfie da IA."""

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


def executar_quebras_e_ia(spark: SparkSession) -> dict[str, object]:
    """Reproduz 3 falhas tipicas de testes/plot e corrige teste fragil de toPandas().equals()."""
    df_atual = executar_pipeline_puro(gerar_eventos_producao(spark), ConfigPipeline())

    # 1A) Quebre: contrato de tipo LongType vs. DoubleType
    schema_errado = StructType(
        [
            StructField("categoria", StringType(), False),
            StructField("qtd_pedidos", LongType(), False),
            StructField("receita_liquida", LongType(), False),
        ]
    )
    erro_schema = ""
    try:
        assertSchemaEqual(df_atual.schema, schema_errado, ignoreNullable=True)
    except Exception as exc:
        erro_schema = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    # 1B) Quebre: exigir ordem identica em teste de agregacao distribuida
    df_trocado = spark.createDataFrame(
        [
            ("Moveis", 2, 1125.0),
            ("Eletronicos", 2, 454.5),
            ("Livros", 2, 180.0),
        ],
        schema=df_atual.schema,
    )
    erro_ordem = ""
    try:
        assertDataFrameEqual(df_atual, df_trocado, checkRowOrder=True)
    except Exception as exc:
        erro_ordem = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    # 1C) Quebre: pedir backend matplotlib no df.plot do Spark 4.3 (apenas plotly suportado)
    erro_backend = ""
    try:
        df_atual.plot(kind="bar", x="categoria", y="receita_liquida", backend="matplotlib")
    except Exception as exc:
        erro_backend = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    # 2) Desconfie da IA: `toPandas().equals()` falha com mesma tabela em outra ordem
    ia_topandas_equals = bool(df_atual.toPandas().equals(df_trocado.toPandas()))
    assertDataFrameEqual(df_atual, df_trocado, checkRowOrder=False, rtol=1e-5)
    auditado_assert_df_igual = True

    return {
        "erro_schema": erro_schema,
        "erro_ordem": erro_ordem,
        "erro_backend": erro_backend,
        "ia_topandas_equals": ia_topandas_equals,
        "auditado_assert_df_igual": auditado_assert_df_igual,
    }


def main() -> None:
    spark = criar_sessao("cap17_ex05_quebre_ia", master="local[2]", particoes_shuffle=2)
    try:
        res = executar_quebras_e_ia(spark)
        print("1) Quebre de proposito:")
        print(f"   Tipo errado no schema   -> {res['erro_schema']}")
        print(f"   checkRowOrder=True      -> {res['erro_ordem']}")
        print(f"   backend='matplotlib'    -> {res['erro_backend']}")
        print("2) Desconfie da IA (teste com toPandas().equals() vs. assertDataFrameEqual):")
        print(f"   IA (df_atual.toPandas().equals(df_trocado.toPandas())) -> {res['ia_topandas_equals']} (falso negativo por ordem!)")
        print(f"   Auditada (assertDataFrameEqual(..., checkRowOrder=False)) -> {res['auditado_assert_df_igual']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
