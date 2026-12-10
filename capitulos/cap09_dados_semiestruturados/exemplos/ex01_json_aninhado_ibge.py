"""Exercicio resolvido/exemplo 1 do Cap. 9: leitura de JSON aninhado real do IBGE."""

from pathlib import Path
import tempfile
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_MUNICIPIOS_PADRAO = (
    Path(__file__).resolve().parents[3]
    / "dados"
    / "abertos"
    / "ibge_localidades"
    / "municipios.json"
)


def _caminho_ou_erro(caminho: Path | str | None) -> Path:
    alvo = Path(caminho) if caminho is not None else CAMINHO_MUNICIPIOS_PADRAO
    if not alvo.exists():
        raise FileNotFoundError(
            f"Arquivo do IBGE nao encontrado em {alvo}. "
            "Execute `uv run python dados/baixar_dados.py` primeiro."
        )
    return alvo


def ler_municipios_ibge(
    spark: SparkSession, caminho: Path | str | None = None
) -> dict[str, object]:
    """Compara leitura sem multiLine vs com multiLine e achata STRUCTs com crase."""
    alvo = _caminho_ou_erro(caminho)

    # Compara leitura de JSON indentado sem multiLine=True (quebra em _corrupt_record)
    with tempfile.TemporaryDirectory() as tmpdir:
        arq_indentado = Path(tmpdir) / "indentado.json"
        arq_indentado.write_text(
            '[\n  {\n    "id": 1100015,\n    "nome": "Alta Floresta D\'Oeste"\n  }\n]\n',
            encoding="utf-8",
        )
        colunas_indentado_sem_multiline = spark.read.json(str(arq_indentado)).columns

    # Com multiLine=True, Spark le toda a arvore STRUCT aninhada (indentada ou minificada)
    df_ibge = spark.read.option("multiLine", True).json(str(alvo))

    df_achatado = df_ibge.select(
        F.col("id").alias("id_municipio"),
        F.col("nome").alias("municipio"),
        F.col("microrregiao.mesorregiao.UF.sigla").alias("uf"),
        F.col("microrregiao.mesorregiao.UF.regiao.nome").alias("regiao"),
        F.col("`regiao-imediata`.`regiao-intermediaria`.nome").alias(
            "regiao_intermediaria"
        ),
    )

    total = df_achatado.count()
    nulos_micro = [
        (r["id"], r["nome"])
        for r in df_ibge.filter(F.col("microrregiao").isNull()).select("id", "nome").collect()
    ]
    top_ufs = [
        (r["uf"], r["qtd_municipios"])
        for r in (
            df_achatado.groupBy("uf")
            .agg(F.count("*").alias("qtd_municipios"))
            .orderBy(F.col("qtd_municipios").desc(), F.col("uf"))
            .limit(5)
            .collect()
        )
    ]

    return {
        "df_ibge": df_ibge,
        "df_achatado": df_achatado,
        "colunas_indentado_sem_multiline": colunas_indentado_sem_multiline,
        "total_municipios": total,
        "nulos_microrregiao": nulos_micro,
        "top_ufs": top_ufs,
    }


def main() -> None:
    spark = criar_sessao("cap09_ex01_json_ibge")
    try:
        res = ler_municipios_ibge(spark)
        print(
            "Colunas ao ler JSON indentado SEM multiLine=True:",
            res["colunas_indentado_sem_multiline"],
        )
        print(f"\nTotal de municipios lidos com multiLine=True: {res['total_municipios']}")
        print(f"Municipios com microrregiao nula: {res['nulos_microrregiao']}")
        print("\nSchema STRUCT do JSON do IBGE:")
        df_ibge: DataFrame = res["df_ibge"]  # type: ignore[assignment]
        df_ibge.printSchema()
        print("Top 5 UFs com mais municipios:")
        for uf, qtd in res["top_ufs"]:  # type: ignore[iterable]
            print(f"  {uf}: {qtd}")
        print("\nAmostra achatada (5 primeiros ordenados por id):")
        df_achatado: DataFrame = res["df_achatado"]  # type: ignore[assignment]
        df_achatado.orderBy("id_municipio").show(5, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
