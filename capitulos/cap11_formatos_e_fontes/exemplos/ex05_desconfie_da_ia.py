"""Exemplo 5 do Cap. 11 (Desconfie da IA): partitionBy em coluna de alta cardinalidade."""

import math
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

from aprendendo_pyspark.escrita import (
    gravar_parquet_verificado,
    verificar_contagem_linhas,
)
from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap11_formatos_e_fontes.exemplos.ex01_formatos_csv_json_parquet_orc import (
    carregar_cvm_ou_amostra,
)

PASTA_IA_PADRAO = Path("saidas/cap11/ia_vs_auditado")


def _medir_consultas_data(
    spark: SparkSession,
    pasta_ia: Path,
    pasta_aud: Path,
    data_alvo: str,
    esperado_n: int,
    esperado_soma: float,
    rodadas: int,
) -> dict[str, object]:
    tempos_ia: list[float] = []
    tempos_aud: list[float] = []
    divergencias: list[str] = []
    filtro = F.col("DT_COMPTC") == F.lit(data_alvo).cast("date")

    for r_idx in range(rodadas):
        t0 = time.perf_counter()
        r_ia = (
            spark.read.parquet(str(pasta_ia))
            .filter(filtro)
            .agg(F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma"))
            .collect()[0]
        )
        tempos_ia.append(round(time.perf_counter() - t0, 3))

        t0 = time.perf_counter()
        r_aud = (
            spark.read.parquet(str(pasta_aud))
            .filter(filtro)
            .agg(F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma"))
            .collect()[0]
        )
        tempos_aud.append(round(time.perf_counter() - t0, 3))

        ni, si = int(r_ia["n"]), float(r_ia["soma"] or 0.0)
        na, sa = int(r_aud["n"]), float(r_aud["soma"] or 0.0)
        ok_n = (ni == esperado_n) and (na == esperado_n)
        ok_soma = math.isclose(si, esperado_soma, rel_tol=1e-9, abs_tol=1e-2) and math.isclose(
            sa, esperado_soma, rel_tol=1e-9, abs_tol=1e-2
        )
        if not (ok_n and ok_soma):
            divergencias.append(
                f"rodada {r_idx + 1}: ia=({ni}, {si:.2f}), auditada=({na}, {sa:.2f}), "
                f"esperado=({esperado_n}, {esperado_soma:.2f})"
            )

    med_ia = round(statistics.median(tempos_ia), 3)
    med_aud = round(statistics.median(tempos_aud), 3)
    return {
        "tempos_ia": tempos_ia,
        "tempos_aud": tempos_aud,
        "mediana_ia_s": med_ia,
        "mediana_aud_s": med_aud,
        "fator_leitura": round(med_ia / med_aud, 2) if med_aud else 0.0,
        "totais_identicos": len(divergencias) == 0,
        "divergencias": divergencias,
    }


def _resumo_dir(pasta: Path) -> dict[str, float | int]:
    pastas = [p for p in pasta.iterdir() if p.is_dir()]
    arqs = [p for p in pasta.rglob("*.parquet") if p.is_file()]
    total_kb = sum(p.stat().st_size for p in arqs) / 1024
    media_kb = (total_kb / len(arqs)) if arqs else 0.0
    return {
        "pastas": len(pastas),
        "arquivos_parquet": len(arqs),
        "kb_medio": round(media_kb, 1),
    }


def comparar_ia_partitionby(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_base: Path | str = PASTA_IA_PADRAO,
    qtd_cnpjs: int = 60,
    rodadas: int = 5,
    medir_disco_conteiner: bool | None = None,
) -> dict[str, object]:
    """Compara partitionBy('CNPJ_FUNDO_CLASSE') vs partitionBy('DT_COMPTC') no mount e /tmp."""
    raiz = Path(pasta_base)
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True, exist_ok=True)

    pasta_parquet_ex01 = Path("saidas/cap11/formatos/parquet_snappy")
    if caminho_csv is None and pasta_parquet_ex01.exists():
        df_base = spark.read.parquet(str(pasta_parquet_ex01))
    else:
        df_base = carregar_cvm_ou_amostra(spark, caminho_csv)

    df_cols = df_base.select(
        "CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "VL_QUOTA"
    )
    datas = [
        r["DT_COMPTC"]
        for r in df_cols.select("DT_COMPTC").distinct().orderBy("DT_COMPTC").limit(4).collect()
    ]
    data_alvo_dt = datas[-1]
    data_alvo = str(data_alvo_dt)
    cnpjs = [
        r["CNPJ_FUNDO_CLASSE"]
        for r in df_cols.filter(F.col("DT_COMPTC") == F.lit(data_alvo_dt))
        .select("CNPJ_FUNDO_CLASSE")
        .distinct()
        .orderBy("CNPJ_FUNDO_CLASSE")
        .limit(qtd_cnpjs)
        .collect()
    ]
    df_recorte = df_cols.filter(
        F.col("DT_COMPTC").isin(datas) & F.col("CNPJ_FUNDO_CLASSE").isin(cnpjs)
    )
    linhas_recorte = df_recorte.collect()
    total_amostra = len(linhas_recorte)
    df_amostra = spark.createDataFrame(linhas_recorte, schema=df_recorte.schema)

    ref_data = (
        df_amostra.filter(F.col("DT_COMPTC") == F.lit(data_alvo_dt))
        .agg(F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma"))
        .collect()[0]
    )
    esperado_n_data = int(ref_data["n"])
    esperado_soma_data = float(ref_data["soma"] or 0.0)

    pasta_ia = raiz / "ia_por_cnpj"
    pasta_auditada = raiz / "auditado_por_data"

    t0 = time.perf_counter()
    _, l_ia = gravar_parquet_verificado(
        df_amostra.repartition(2),
        pasta_ia,
        total_amostra,
        partition_by="CNPJ_FUNDO_CLASSE",
        contexto="ex05_ia_cnpj",
    )
    escrita_ia_s = round(time.perf_counter() - t0, 3)
    verificar_contagem_linhas(total_amostra, l_ia, "ex05_ia_cnpj")

    t0 = time.perf_counter()
    _, l_aud = gravar_parquet_verificado(
        df_amostra.repartition(1, "DT_COMPTC"),
        pasta_auditada,
        total_amostra,
        partition_by="DT_COMPTC",
        contexto="ex05_auditado_data",
    )
    escrita_auditada_s = round(time.perf_counter() - t0, 3)
    verificar_contagem_linhas(total_amostra, l_aud, "ex05_auditado_data")

    resumo_ia = _resumo_dir(pasta_ia)
    resumo_auditado = _resumo_dir(pasta_auditada)
    bench_montada = _medir_consultas_data(
        spark, pasta_ia, pasta_auditada, data_alvo, esperado_n_data, esperado_soma_data, rodadas
    )

    bench_conteiner: dict[str, object] | None = None
    deve_medir_tmp = (
        medir_disco_conteiner
        if medir_disco_conteiner is not None
        else (sys.platform != "win32" and not str(raiz.resolve()).startswith("/tmp"))
    )
    if deve_medir_tmp:
        tmp_raiz = Path("/tmp/cap11_ex05_disco_conteiner")
        if tmp_raiz.exists():
            shutil.rmtree(tmp_raiz)
        p_tmp_ia = tmp_raiz / "ia_por_cnpj"
        p_tmp_aud = tmp_raiz / "auditado_por_data"

        t0 = time.perf_counter()
        gravar_parquet_verificado(
            df_amostra.repartition(2),
            p_tmp_ia,
            total_amostra,
            partition_by="CNPJ_FUNDO_CLASSE",
            usar_staging_tmp=False,
            contexto="ex05_tmp_ia",
        )
        t_w_ia_tmp = round(time.perf_counter() - t0, 3)

        t0 = time.perf_counter()
        gravar_parquet_verificado(
            df_amostra.repartition(1, "DT_COMPTC"),
            p_tmp_aud,
            total_amostra,
            partition_by="DT_COMPTC",
            usar_staging_tmp=False,
            contexto="ex05_tmp_aud",
        )
        t_w_aud_tmp = round(time.perf_counter() - t0, 3)

        bc = _medir_consultas_data(
            spark, p_tmp_ia, p_tmp_aud, data_alvo, esperado_n_data, esperado_soma_data, rodadas
        )
        bc["escrita_ia_s"] = t_w_ia_tmp
        bc["escrita_auditada_s"] = t_w_aud_tmp
        bc["fator_escrita"] = round(t_w_ia_tmp / t_w_aud_tmp, 2) if t_w_aud_tmp else 0.0
        bench_conteiner = bc
        shutil.rmtree(tmp_raiz, ignore_errors=True)

    return {
        "cnpjs_na_amostra": len(cnpjs),
        "datas_na_janela": [str(d) for d in datas],
        "data_alvo": data_alvo,
        "linhas_na_data_alvo": esperado_n_data,
        "soma_na_data_alvo": round(esperado_soma_data, 2),
        "escrita_ia_s": escrita_ia_s,
        "escrita_auditada_s": escrita_auditada_s,
        "fator_escrita_montada": round(escrita_ia_s / escrita_auditada_s, 2) if escrita_auditada_s else 0.0,
        "layout_ia": resumo_ia,
        "layout_auditado": resumo_auditado,
        "tempos_leitura_ia": bench_montada["tempos_ia"],
        "tempos_leitura_auditada": bench_montada["tempos_aud"],
        "mediana_ia_s": bench_montada["mediana_ia_s"],
        "mediana_auditada_s": bench_montada["mediana_aud_s"],
        "fator_leitura_montada": bench_montada["fator_leitura"],
        "totais_identicos": bench_montada["totais_identicos"],
        "divergencias": bench_montada["divergencias"],
        "bench_disco_conteiner": bench_conteiner,
    }


def main() -> None:
    spark = criar_sessao(
        "cap11_ex05_ia", master="local[2]", particoes_shuffle=4, memoria_driver="512m"
    )
    try:
        res = comparar_ia_partitionby(spark, rodadas=5)
        print(
            f"Amostra controlada com {res['cnpjs_na_amostra']} CNPJs | datas={res['datas_na_janela']} "
            f"| consulta em DT_COMPTC={res['data_alvo']} ({res['linhas_na_data_alvo']} linhas):"
        )
        print(
            f"[Staging/Mount] IA (partitionBy CNPJ)       -> escrita={res['escrita_ia_s']:.3f} s | {res['layout_ia']}"
        )
        print(
            f"[Staging/Mount] Auditado (partitionBy DATA) -> escrita={res['escrita_auditada_s']:.3f} s | {res['layout_auditado']}"
        )
        print(
            f"[Pasta montada /app/saidas] IA={res['tempos_leitura_ia']} -> mediana {res['mediana_ia_s']:.3f} s | "
            f"Auditada={res['tempos_leitura_auditada']} -> mediana {res['mediana_auditada_s']:.3f} s | "
            f"fator leitura={res['fator_leitura_montada']:.2f}x"
        )
        if res["bench_disco_conteiner"]:
            bc = res["bench_disco_conteiner"]
            print(
                f"[Disco do conteiner /tmp]   escrita IA={bc['escrita_ia_s']:.3f} s vs Auditada={bc['escrita_auditada_s']:.3f} s (fator={bc['fator_escrita']:.2f}x)"
            )
            print(
                f"[Disco do conteiner /tmp]   IA={bc['tempos_ia']} -> mediana {bc['mediana_ia_s']:.3f} s | "
                f"Auditada={bc['tempos_aud']} -> mediana {bc['mediana_aud_s']:.3f} s | "
                f"fator leitura={bc['fator_leitura']:.2f}x"
            )
        print(
            f"Totais identicos (contagem + soma VL_PATRIM_LIQ): {res['totais_identicos']} "
            f"| divergencias={res['divergencias']}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
