"""Solucoes comentadas dos exercicios do Capitulo 10."""

import json
from pathlib import Path
from typing import Iterator, Tuple

import pyarrow as pa
import pyarrow.compute as pc
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition
import pyspark.sql.functions as F


def converter_udf_em_nativa(df_fundos: DataFrame) -> DataFrame:
    return df_fundos.select(
        F.regexp_replace(F.col("cnpj"), r"\D", "").alias("cnpj_limpo"),
        F.when(F.col("vl_patrimonio") >= 10_000_000.0, F.lit("ALTO"))
        .otherwise(F.lit("PADRAO"))
        .alias("faixa_pl"),
    ).orderBy("cnpj_limpo")


def criar_arrow_udf_score():
    @F.arrow_udf("double")
    def _calcular_score(valor_a: pa.Array, valor_b: pa.Array) -> pa.Array:
        cond = pc.greater(valor_a, valor_b)
        calculado = pc.round(pc.multiply(pc.subtract(valor_a, valor_b), 0.15), 2)
        return pc.if_else(cond, calculado, 0.0)

    return _calcular_score


def registrar_e_executar_extensoes(
    spark: SparkSession, caminho_jsonl: Path | str
) -> dict[str, DataFrame]:
    @F.udtf(returnType="tag: string")
    class DesdobrarTags:
        def eval(self, texto: str | None) -> Iterator[Tuple[str]]:
            if texto is None:
                return
            for parte in texto.split(","):
                limpa = parte.strip()
                if limpa:
                    yield (limpa,)

    class CatalogoJsonlReader(DataSourceReader):
        def __init__(self, caminho: str) -> None:
            self.caminho = Path(caminho)

        def read(self, partition: InputPartition) -> Iterator[Tuple[int, str]]:
            for linha in self.caminho.read_text(encoding="utf-8").splitlines():
                if not linha.strip():
                    continue
                obj = json.loads(linha)
                yield (int(obj["id"]), str(obj["categoria"]))

    class CatalogoJsonlDataSource(DataSource):
        @classmethod
        def name(cls) -> str:
            return "catalogo_jsonl"

        def schema(self) -> str:
            return "id INT, categoria STRING"

        def reader(self, schema) -> DataSourceReader:
            return CatalogoJsonlReader(self.options["path"])

    spark.udtf.register("desdobrar_tags", DesdobrarTags)
    spark.dataSource.register(CatalogoJsonlDataSource)

    df_fonte = (
        spark.read.format("catalogo_jsonl")
        .option("path", str(caminho_jsonl))
        .load()
        .orderBy("id")
    )
    df_tags = spark.sql(
        "SELECT * FROM desdobrar_tags('spark, delta , python')"
    ).orderBy("tag")
    return {"df_fonte": df_fonte, "df_tags": df_tags}
