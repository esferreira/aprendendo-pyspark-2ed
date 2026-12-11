"""Exemplo 2 do Cap. 11: modos de escrita, partitionBy, PartitionFilters e maxRecordsPerFile."""

from pathlib import Path
import shutil
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.utils import AnalysisException

from aprendendo_pyspark.diagnostico import plano_fisico
from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap11_formatos_e_fontes.exemplos.ex01_formatos_csv_json_parquet_orc import (
    carregar_cvm_ou_amostra,
)

PASTA_MODOS_PADRAO = Path("saidas/cap11/modos_demo")
PASTA_PARTICOES_PADRAO = Path("saidas/cap11/particoes")


def demonstrar_modos_escrita(
    spark: SparkSession, pasta_base: Path | str = PASTA_MODOS_PADRAO
) -> dict[str, object]:
    """Testa overwrite, ignore, append e o erro padrao errorifexists."""
    alvo = Path(pasta_base)
    if alvo.exists():
        shutil.rmtree(alvo)
    alvo.mkdir(parents=True, exist_ok=True)

    df_lote = spark.createDataFrame(
        [(1, "SP"), (2, "RJ"), (3, "MG")],
        ["id", "uf"],
    )

    df_lote.write.mode("overwrite").parquet(str(alvo))
    apos_overwrite = spark.read.parquet(str(alvo)).count()

    df_lote.write.mode("ignore").parquet(str(alvo))
    apos_ignore = spark.read.parquet(str(alvo)).count()

    df_lote.write.mode("append").parquet(str(alvo))
    apos_append = spark.read.parquet(str(alvo)).count()

    df_lote.write.mode("overwrite").parquet(str(alvo))
    apos_segundo_overwrite = spark.read.parquet(str(alvo)).count()

    erro_padrao = ""
    try:
        df_lote.write.mode("errorifexists").parquet(str(alvo))
    except AnalysisException as exc:
        erro_padrao = str(exc).splitlines()[0]

    return {
        "apos_overwrite": apos_overwrite,
        "apos_ignore": apos_ignore,
        "apos_append": apos_append,
        "apos_segundo_overwrite": apos_segundo_overwrite,
        "erro_errorifexists": erro_padrao,
    }


def demonstrar_particionamento(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_base: Path | str = PASTA_PARTICOES_PADRAO,
) -> dict[str, object]:
    """Compara partitionBy + repartition/coalesce/maxRecordsPerFile e prova PartitionFilters."""
    raiz = Path(pasta_base)
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True, exist_ok=True)

    df_cvm = carregar_cvm_ou_amostra(spark, caminho_csv)
    datas = [
        r["DT_COMPTC"]
        for r in df_cvm.select("DT_COMPTC").distinct().orderBy("DT_COMPTC").limit(4).collect()
    ]
    df_recorte = df_cvm.filter(F.col("DT_COMPTC").isin(datas)).select(
        "CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "CAPTC_DIA"
    )
    total_recorte = df_recorte.count()

    dest_rep4 = raiz / "repartition4"
    dest_coal1 = raiz / "coalesce1"
    dest_max = raiz / "max_records_15k"

    df_recorte.repartition(4).write.mode("overwrite").partitionBy("DT_COMPTC").parquet(
        str(dest_rep4)
    )
    df_recorte.coalesce(1).write.mode("overwrite").partitionBy("DT_COMPTC").parquet(
        str(dest_coal1)
    )
    df_recorte.repartition(1, "DT_COMPTC").write.mode("overwrite").option(
        "maxRecordsPerFile", 15_000
    ).partitionBy("DT_COMPTC").parquet(str(dest_max))

    def _contar_layout(pasta: Path) -> dict[str, int]:
        pastas = [p for p in pasta.iterdir() if p.is_dir() and p.name.startswith("DT_COMPTC=")]
        arquivos = [p for p in pasta.rglob("*.parquet") if p.is_file()]
        return {"pastas_particao": len(pastas), "arquivos_parquet": len(arquivos)}

    primeira_data = str(datas[0])
    df_filtrado = (
        spark.read.parquet(str(dest_max))
        .filter(F.col("DT_COMPTC") == F.lit(primeira_data).cast("date"))
        .select("CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ")
    )
    plano_poda = plano_fisico(df_filtrado)
    linhas_data = df_filtrado.count()

    return {
        "datas_usadas": [str(d) for d in datas],
        "total_recorte": total_recorte,
        "layouts": {
            "repartition_4": _contar_layout(dest_rep4),
            "coalesce_1": _contar_layout(dest_coal1),
            "maxRecordsPerFile_15k": _contar_layout(dest_max),
        },
        "primeira_data": primeira_data,
        "linhas_primeira_data": linhas_data,
        "plano_partition_pruning": plano_poda,
    }


def main() -> None:
    spark = criar_sessao("cap11_ex02_particoes", master="local[2]", particoes_shuffle=4)
    try:
        modos = demonstrar_modos_escrita(spark)
        print("--- 4 modos de escrita ---")
        for chave, valor in modos.items():
            print(f"{chave}: {valor}")

        part = demonstrar_particionamento(spark)
        print(f"\n--- partitionBy('DT_COMPTC') em {len(part['datas_usadas'])} datas ({part['total_recorte']} linhas) ---")
        for nome, stats in part["layouts"].items():
            print(
                f"{nome:<22} -> pastas={stats['pastas_particao']} | "
                f"arquivos_parquet={stats['arquivos_parquet']}"
            )
        print(f"\nLeitura filtrada para DT_COMPTC = {part['primeira_data']} ({part['linhas_primeira_data']} linhas):")
        print(part["plano_partition_pruning"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
