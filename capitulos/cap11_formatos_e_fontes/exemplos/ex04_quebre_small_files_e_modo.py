"""Exemplo 4 do Cap. 11 (Quebre de proposito): PATH_ALREADY_EXISTS e small files."""

from pathlib import Path
import shutil
import statistics
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.utils import AnalysisException

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap11_formatos_e_fontes.exemplos.ex01_formatos_csv_json_parquet_orc import (
    carregar_cvm_ou_amostra,
)

PASTA_QUEBRE_PADRAO = Path("saidas/cap11/small_files")


def demonstrar_quebras_escrita(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_base: Path | str = PASTA_QUEBRE_PADRAO,
    rodadas: int = 3,
) -> dict[str, object]:
    """Reproduz PATH_ALREADY_EXISTS e o problema de 200 arquivos pequenos vs 1 compactado."""
    raiz = Path(pasta_base)
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True, exist_ok=True)

    pasta_erro = raiz / "erro_modo"
    df_mini = spark.createDataFrame([(1, "teste")], ["id", "status"])
    df_mini.write.parquet(str(pasta_erro))

    erro_modo_padrao = ""
    try:
        df_mini.write.parquet(str(pasta_erro))
    except AnalysisException as exc:
        erro_modo_padrao = str(exc).splitlines()[0]

    df_amostra = carregar_cvm_ou_amostra(spark, caminho_csv).limit(50_000)
    pasta_frag = raiz / "fragmentado_200"
    pasta_comp = raiz / "compactado_1"

    df_amostra.repartition(200).write.mode("overwrite").parquet(str(pasta_frag))
    df_amostra.coalesce(1).write.mode("overwrite").parquet(str(pasta_comp))

    def _stats_parquet(pasta: Path) -> dict[str, float | int]:
        arqs = list(pasta.glob("*.parquet"))
        total_b = sum(p.stat().st_size for p in arqs)
        media_kb = (total_b / len(arqs) / 1024) if arqs else 0.0
        return {
            "arquivos": len(arqs),
            "kb_total": round(total_b / 1024, 1),
            "kb_medio": round(media_kb, 1),
        }

    st_frag = _stats_parquet(pasta_frag)
    st_comp = _stats_parquet(pasta_comp)

    tempos_frag: list[float] = []
    tempos_comp: list[float] = []
    totais_iguais = True

    for _ in range(rodadas):
        t0 = time.perf_counter()
        r_frag = (
            spark.read.parquet(str(pasta_frag))
            .agg(F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma"))
            .collect()[0]
        )
        tempos_frag.append(round(time.perf_counter() - t0, 3))

        t0 = time.perf_counter()
        r_comp = (
            spark.read.parquet(str(pasta_comp))
            .agg(F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma"))
            .collect()[0]
        )
        tempos_comp.append(round(time.perf_counter() - t0, 3))

        if int(r_frag["n"]) != int(r_comp["n"]):
            totais_iguais = False

    return {
        "erro_modo_padrao": erro_modo_padrao,
        "fragmentado": st_frag,
        "compactado": st_comp,
        "tempos_fragmentado": tempos_frag,
        "tempos_compactado": tempos_comp,
        "mediana_fragmentado_s": round(statistics.median(tempos_frag), 3),
        "mediana_compactado_s": round(statistics.median(tempos_comp), 3),
        "totais_iguais": totais_iguais,
    }


def main() -> None:
    spark = criar_sessao("cap11_ex04_quebre", master="local[2]", particoes_shuffle=4)
    try:
        res = demonstrar_quebras_escrita(spark)
        print("1) Quebra do modo padrao (errorifexists):")
        print(f"   {res['erro_modo_padrao']}")
        print("\n2) Small files (50.000 linhas em 200 arquivos vs 1 arquivo):")
        print(f"   Fragmentado: {res['fragmentado']}")
        print(f"   Compactado : {res['compactado']}")
        print(
            f"   Leitura fragmentado (rodadas): {res['tempos_fragmentado']} "
            f"-> mediana {res['mediana_fragmentado_s']:.3f} s"
        )
        print(
            f"   Leitura compactado  (rodadas): {res['tempos_compactado']} "
            f"-> mediana {res['mediana_compactado_s']:.3f} s"
        )
        print(f"   Totais identicos: {res['totais_iguais']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
