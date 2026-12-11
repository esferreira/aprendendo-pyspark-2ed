"""Exemplo 4 do Cap. 11 (Quebre de proposito): PATH_ALREADY_EXISTS e small files."""

import math
from pathlib import Path
import shutil
import statistics
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.utils import AnalysisException

from aprendendo_pyspark.escrita import (
    gravar_parquet_verificado,
    verificar_contagem_linhas,
)
from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap11_formatos_e_fontes.exemplos.ex01_formatos_csv_json_parquet_orc import (
    carregar_cvm_ou_amostra,
)

PASTA_QUEBRE_PADRAO = Path("saidas/cap11/small_files")


def _medir_e_validar(
    spark: SparkSession,
    pasta_frag: Path,
    pasta_comp: Path,
    esperado_n: int,
    esperado_soma: float,
    rodadas: int,
) -> dict[str, object]:
    tempos_frag: list[float] = []
    tempos_comp: list[float] = []
    divergencias: list[str] = []

    for r_idx in range(rodadas):
        t0 = time.perf_counter()
        row_f = (
            spark.read.parquet(str(pasta_frag))
            .agg(F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma"))
            .collect()[0]
        )
        tempos_frag.append(round(time.perf_counter() - t0, 3))

        t0 = time.perf_counter()
        row_c = (
            spark.read.parquet(str(pasta_comp))
            .agg(F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma"))
            .collect()[0]
        )
        tempos_comp.append(round(time.perf_counter() - t0, 3))

        nf, sf = int(row_f["n"]), float(row_f["soma"] or 0.0)
        nc, sc = int(row_c["n"]), float(row_c["soma"] or 0.0)
        ok_n = (nf == esperado_n) and (nc == esperado_n)
        ok_soma = math.isclose(sf, esperado_soma, rel_tol=1e-9, abs_tol=1e-2) and math.isclose(
            sc, esperado_soma, rel_tol=1e-9, abs_tol=1e-2
        )
        if not (ok_n and ok_soma):
            divergencias.append(
                f"rodada {r_idx + 1}: frag=({nf}, {sf:.2f}), comp=({nc}, {sc:.2f}), "
                f"esperado=({esperado_n}, {esperado_soma:.2f})"
            )

    med_f = round(statistics.median(tempos_frag), 3)
    med_c = round(statistics.median(tempos_comp), 3)
    return {
        "tempos_fragmentado": tempos_frag,
        "tempos_compactado": tempos_comp,
        "mediana_fragmentado_s": med_f,
        "mediana_compactado_s": med_c,
        "fator": round(med_f / med_c, 2) if med_c else 0.0,
        "totais_identicos": len(divergencias) == 0,
        "divergencias": divergencias,
    }


def _stats_parquet(pasta: Path) -> dict[str, float | int]:
    arqs = list(pasta.glob("*.parquet"))
    total_b = sum(p.stat().st_size for p in arqs)
    media_kb = (total_b / len(arqs) / 1024) if arqs else 0.0
    return {
        "arquivos": len(arqs),
        "kb_total": round(total_b / 1024, 1),
        "kb_medio": round(media_kb, 1),
    }


def demonstrar_quebras_escrita(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_base: Path | str = PASTA_QUEBRE_PADRAO,
    rodadas: int = 5,
    medir_disco_conteiner: bool | None = None,
) -> dict[str, object]:
    """Reproduz PATH_ALREADY_EXISTS e small files (200 vs 1) no mount e no disco do conteiner."""
    raiz = Path(pasta_base)
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True, exist_ok=True)

    pasta_erro = raiz / "erro_modo"
    df_mini = spark.createDataFrame([(1, "teste")], ["id", "status"])
    gravar_parquet_verificado(df_mini, pasta_erro, 1, contexto="ex04_erro_inicial")

    erro_modo_padrao = ""
    try:
        df_mini.write.parquet(str(pasta_erro))
    except AnalysisException as exc:
        erro_modo_padrao = str(exc).splitlines()[0]

    # Prepara base compacta unica de ate 50.000 linhas para evitar dupla leitura/cache do CSV
    base_tmp = Path("/tmp/cap11_ex04_base.parquet")
    if base_tmp.exists():
        shutil.rmtree(base_tmp)
    carregar_cvm_ou_amostra(spark, caminho_csv).limit(50_000).coalesce(1).write.mode(
        "overwrite"
    ).parquet(str(base_tmp))

    df_amostra: DataFrame = spark.read.parquet(str(base_tmp))
    ref = df_amostra.agg(F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma")).collect()[0]
    esperado_n = int(ref["n"])
    esperado_soma = float(ref["soma"] or 0.0)

    pasta_frag = raiz / "fragmentado_200"
    pasta_comp = raiz / "compactado_1"

    arqs_f, linhas_f = gravar_parquet_verificado(
        df_amostra.repartition(200),
        pasta_frag,
        esperado_n,
        contexto="ex04_fragmentado_200",
    )
    verificar_contagem_linhas(esperado_n, linhas_f, "ex04_fragmentado_200")
    if arqs_f != 200:
        raise RuntimeError(f"[INTEGRIDADE] Esperado 200 arquivos em {pasta_frag}, encontrado {arqs_f}.")

    arqs_c, linhas_c = gravar_parquet_verificado(
        df_amostra.coalesce(1),
        pasta_comp,
        esperado_n,
        contexto="ex04_compactado_1",
    )
    verificar_contagem_linhas(esperado_n, linhas_c, "ex04_compactado_1")
    if arqs_c != 1:
        raise RuntimeError(f"[INTEGRIDADE] Esperado 1 arquivo em {pasta_comp}, encontrado {arqs_c}.")

    st_frag = _stats_parquet(pasta_frag)
    st_comp = _stats_parquet(pasta_comp)
    bench_montada = _medir_e_validar(spark, pasta_frag, pasta_comp, esperado_n, esperado_soma, rodadas)

    bench_conteiner: dict[str, object] | None = None
    deve_medir_tmp = (
        medir_disco_conteiner
        if medir_disco_conteiner is not None
        else (sys.platform != "win32" and not str(raiz.resolve()).startswith("/tmp"))
    )
    if deve_medir_tmp:
        tmp_raiz = Path("/tmp/cap11_ex04_disco_conteiner")
        if tmp_raiz.exists():
            shutil.rmtree(tmp_raiz)
        p_tmp_f = tmp_raiz / "fragmentado_200"
        p_tmp_c = tmp_raiz / "compactado_1"
        gravar_parquet_verificado(
            df_amostra.repartition(200),
            p_tmp_f,
            esperado_n,
            usar_staging_tmp=False,
            contexto="ex04_tmp_frag",
        )
        gravar_parquet_verificado(
            df_amostra.coalesce(1),
            p_tmp_c,
            esperado_n,
            usar_staging_tmp=False,
            contexto="ex04_tmp_comp",
        )
        bench_conteiner = _medir_e_validar(
            spark, p_tmp_f, p_tmp_c, esperado_n, esperado_soma, rodadas
        )
        shutil.rmtree(tmp_raiz, ignore_errors=True)

    shutil.rmtree(base_tmp, ignore_errors=True)

    return {
        "erro_modo_padrao": erro_modo_padrao,
        "linhas_esperadas": esperado_n,
        "soma_esperada": round(esperado_soma, 2),
        "fragmentado": st_frag,
        "compactado": st_comp,
        "tempos_fragmentado": bench_montada["tempos_fragmentado"],
        "tempos_compactado": bench_montada["tempos_compactado"],
        "mediana_fragmentado_s": bench_montada["mediana_fragmentado_s"],
        "mediana_compactado_s": bench_montada["mediana_compactado_s"],
        "fator_montada": bench_montada["fator"],
        "totais_identicos": bench_montada["totais_identicos"],
        "divergencias": bench_montada["divergencias"],
        "bench_disco_conteiner": bench_conteiner,
    }


def main() -> None:
    spark = criar_sessao(
        "cap11_ex04_quebre", master="local[2]", particoes_shuffle=4, memoria_driver="512m"
    )
    try:
        res = demonstrar_quebras_escrita(spark, rodadas=5)
        print("1) Quebra do modo padrao (errorifexists):")
        print(f"   {res['erro_modo_padrao']}")
        print(f"\n2) Small files ({res['linhas_esperadas']} linhas em 200 arquivos vs 1 arquivo):")
        print(f"   Fragmentado: {res['fragmentado']}")
        print(f"   Compactado : {res['compactado']}")
        print(
            f"   [Pasta montada /app/saidas] Fragmentado={res['tempos_fragmentado']} -> mediana {res['mediana_fragmentado_s']:.3f} s | "
            f"Compactado={res['tempos_compactado']} -> mediana {res['mediana_compactado_s']:.3f} s | "
            f"fator={res['fator_montada']:.2f}x"
        )
        if res["bench_disco_conteiner"]:
            bc = res["bench_disco_conteiner"]
            print(
                f"   [Disco do conteiner /tmp]   Fragmentado={bc['tempos_fragmentado']} -> mediana {bc['mediana_fragmentado_s']:.3f} s | "
                f"Compactado={bc['tempos_compactado']} -> mediana {bc['mediana_compactado_s']:.3f} s | "
                f"fator={bc['fator']:.2f}x"
            )
        print(
            f"   Totais identicos (contagem + soma VL_PATRIM_LIQ): {res['totais_identicos']} "
            f"| divergencias={res['divergencias']}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
