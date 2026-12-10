"""Exemplo 3 do Cap. 10: fonte de dados personalizada via Python Data Source API."""

import json
from pathlib import Path
from typing import Iterator, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition
import pyspark.sql.functions as F
import pyspark.sql.types as T

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_MUNICIPIOS_PADRAO = (
    Path(__file__).resolve().parents[3]
    / "dados"
    / "abertos"
    / "ibge_localidades"
    / "municipios.json"
)


class IbgeMunicipiosReader(DataSourceReader):
    """Leitor em fatias (partitions) para o JSON de municipios do IBGE."""

    def __init__(self, options: dict[str, str]) -> None:
        self.caminho = Path(options.get("path", str(CAMINHO_MUNICIPIOS_PADRAO)))
        self.uf_filtro = options.get("uf")
        self.num_particoes = max(1, int(options.get("numPartitions", "2")))

    def partitions(self) -> list[InputPartition]:
        if not self.caminho.exists():
            raise FileNotFoundError(
                f"Arquivo IBGE nao encontrado em {self.caminho}. "
                "Execute `uv run python dados/baixar_dados.py`."
            )
        dados = json.loads(self.caminho.read_text(encoding="utf-8"))
        total = len(dados)
        tamanho_fatia = max(1, (total + self.num_particoes - 1) // self.num_particoes)
        fatias: list[InputPartition] = []
        for inicio in range(0, total, tamanho_fatia):
            fatias.append(InputPartition((inicio, min(inicio + tamanho_fatia, total))))
        return fatias

    def read(self, partition: InputPartition) -> Iterator[Tuple[int, str, str]]:
        inicio, fim = partition.value
        dados = json.loads(self.caminho.read_text(encoding="utf-8"))
        for item in dados[inicio:fim]:
            micro = item.get("microrregiao") or {}
            meso = micro.get("mesorregiao") or {}
            uf = (meso.get("UF") or {}).get("sigla") or ""
            if self.uf_filtro and uf != self.uf_filtro:
                continue
            yield (int(item["id"]), str(item["nome"]), str(uf))


class IbgeMunicipiosDataSource(DataSource):
    """Data Source Python para ler municipios do IBGE como DataFrame nativo."""

    @classmethod
    def name(cls) -> str:
        return "ibge_municipios"

    def schema(self) -> T.StructType:
        return T.StructType(
            [
                T.StructField("id_municipio", T.IntegerType(), False),
                T.StructField("municipio", T.StringType(), False),
                T.StructField("uf", T.StringType(), False),
            ]
        )

    def reader(self, schema: T.StructType) -> DataSourceReader:
        return IbgeMunicipiosReader(self.options)


def ler_via_data_source(
    spark: SparkSession,
    caminho: Path | str | None = None,
    uf: str | None = None,
) -> dict[str, object]:
    """Registra IbgeMunicipiosDataSource e le municipios via spark.read.format()."""
    spark.dataSource.register(IbgeMunicipiosDataSource)
    alvo = Path(caminho) if caminho is not None else CAMINHO_MUNICIPIOS_PADRAO
    leitor = spark.read.format("ibge_municipios").option("path", str(alvo))
    if uf:
        leitor = leitor.option("uf", uf)
    df = leitor.load().orderBy("id_municipio")
    return {
        "df": df,
        "num_particoes": df.select(F.spark_partition_id()).distinct().count(),
        "total": df.count(),
    }


def main() -> None:
    spark = criar_sessao("cap10_ex03_python_datasource")
    try:
        res = ler_via_data_source(spark, uf="RR")
        print(
            f"Municipios de RR lidos via Python Data Source: {res['total']} | "
            f"Particoes: {res['num_particoes']}"
        )
        res["df"].show(10, truncate=False)  # type: ignore[union-attr]
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
