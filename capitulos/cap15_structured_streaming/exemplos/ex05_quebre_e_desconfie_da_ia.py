"""Exemplo 5 do Cap. 15: Quebre de proposito (sem schema/watermark) + Desconfie da IA."""

from __future__ import annotations

import os
from pathlib import Path
import statistics
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap15_structured_streaming.exemplos._comum_cap15 import (
    SCHEMA_PEDIDOS,
    escrever_lote_json,
    preparar_diretorio_limpo,
)

_CATEGORIAS = ("Eletronicos", "Livros", "Moveis")


def _escrever_lote_sintetico(
    pasta: Path,
    nome: str,
    prefixo: str,
    hora: int,
    n_linhas: int,
) -> Path:
    """Gera JSON Lines sintetico em disco usando escrita atomica (.tmp -> replace)."""
    pasta.mkdir(parents=True, exist_ok=True)
    destino = pasta / nome
    temporario = pasta / f".{nome}.tmp"
    hh = hora % 24
    linhas = [
        (
            f'{{"id_pedido": "{prefixo}-{j:05d}", '
            f'"cliente": "Cli_{j % 50}", '
            f'"categoria": "{_CATEGORIAS[j % 3]}", '
            f'"valor": {float((j % 100) + 10):.1f}, '
            f'"event_time": "2026-11-10T{hh:02d}:{(j % 60):02d}:00Z"}}'
        )
        for j in range(n_linhas)
    ]
    temporario.write_text("\n".join(linhas) + "\n", encoding="utf-8")
    os.replace(temporario, destino)
    return destino


def _medir_cenario_incremental(
    spark: SparkSession,
    pasta_cenario: Path,
    arquivos_iniciais: int,
    linhas_por_arquivo: int,
    rodadas: int,
) -> dict[str, object]:
    """Compara Full Batch Overwrite vs. availableNow=True sobre o historico configurado."""
    preparar_diretorio_limpo(pasta_cenario)
    ent_stream = pasta_cenario / "entrada_bench"
    out_ia = pasta_cenario / "out_ia"
    out_aud = pasta_cenario / "out_aud"
    ckpt_aud = pasta_cenario / "ckpt_aud"

    for idx in range(arquivos_iniciais):
        _escrever_lote_sintetico(ent_stream, f"hora_{idx:02d}.json", f"H-{idx:02d}", idx, linhas_por_arquivo)

    # Aquecimento e carga inicial do checkpoint fora da cronometragem
    spark.read.schema(SCHEMA_PEDIDOS).json(str(ent_stream)).groupBy("categoria").count().collect()
    q_prep = (
        spark.readStream.schema(SCHEMA_PEDIDOS)
        .json(str(ent_stream))
        .writeStream.format("parquet")
        .option("checkpointLocation", str(ckpt_aud))
        .trigger(availableNow=True)
        .outputMode("append")
        .start(str(out_aud))
    )
    q_prep.awaitTermination()

    tempos_ia: list[float] = []
    tempos_aud: list[float] = []
    linhas_ia = 0
    linhas_aud_lote = 0
    total_final_ia = 0
    total_final_aud = 0
    ativa_apos_aud = True

    for r_idx in range(rodadas):
        # Chega 1 novo arquivo horario!
        _escrever_lote_sintetico(
            ent_stream,
            f"hora_nova_{r_idx:02d}.json",
            f"N-{r_idx:02d}",
            (arquivos_iniciais + r_idx) % 24,
            linhas_por_arquivo,
        )

        def _medir_ia() -> None:
            nonlocal linhas_ia, total_final_ia
            t0 = time.perf_counter()
            (
                spark.read.schema(SCHEMA_PEDIDOS)
                .json(str(ent_stream))
                .write.mode("overwrite")
                .parquet(str(out_ia))
            )
            tempos_ia.append(round(time.perf_counter() - t0, 3))
            linhas_ia = spark.read.parquet(str(out_ia)).count()
            total_final_ia = linhas_ia

        def _medir_aud() -> None:
            nonlocal linhas_aud_lote, total_final_aud, ativa_apos_aud
            t0 = time.perf_counter()
            q = (
                spark.readStream.schema(SCHEMA_PEDIDOS)
                .json(str(ent_stream))
                .writeStream.format("parquet")
                .option("checkpointLocation", str(ckpt_aud))
                .trigger(availableNow=True)
                .outputMode("append")
                .start(str(out_aud))
            )
            q.awaitTermination()
            tempos_aud.append(round(time.perf_counter() - t0, 3))
            ativa_apos_aud = bool(q.isActive)
            linhas_aud_lote = sum(int(p.get("numInputRows", 0) or 0) for p in q.recentProgress)
            total_final_aud = spark.read.parquet(str(out_aud)).count()

        if r_idx % 2 == 0:
            _medir_ia()
            _medir_aud()
        else:
            _medir_aud()
            _medir_ia()

    med_ia = round(statistics.median(tempos_ia), 3)
    med_aud = round(statistics.median(tempos_aud), 3)
    arquivos_finais = arquivos_iniciais + rodadas
    return {
        "arquivos_finais": int(arquivos_finais),
        "linhas_lidas_ia": int(linhas_ia),
        "linhas_lidas_available_now": int(linhas_aud_lote),
        "total_final_ia": int(total_final_ia),
        "total_final_available_now": int(total_final_aud),
        "ativa_apos_available_now": ativa_apos_aud,
        "tempos_ia": tempos_ia,
        "tempos_available_now": tempos_aud,
        "mediana_ia_s": med_ia,
        "mediana_available_now_s": med_aud,
        "ganho_x": round(med_ia / med_aud, 2) if med_aud else 0.0,
        "reducao_leitura_x": round(linhas_ia / max(linhas_aud_lote, 1), 1),
    }


def executar_quebras_e_ia(
    spark: SparkSession,
    pasta_base: Path,
    arquivos_iniciais: int = 24,
    linhas_por_arquivo: int = 75_000,
    rodadas: int = 3,
    rodar_cenario_pequeno: bool = True,
) -> dict[str, object]:
    """Valida 2 erros comuns de streaming e mede volume pequeno vs. historico acumulado."""
    preparar_diretorio_limpo(pasta_base)

    # 1. QUEBRE DE PROPOSITO
    ent_q = pasta_base / "entrada_quebra"
    escrever_lote_json(
        ent_q,
        "q_01.json",
        [{"id_pedido": "Q-1", "cliente": "Ana", "categoria": "Livros", "valor": 40.0, "event_time": "2026-11-10T10:00:00Z"}],
    )

    erro_sem_schema = ""
    try:
        spark.readStream.json(str(ent_q))
    except Exception as exc:
        erro_sem_schema = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    erro_append_sem_wm = ""
    try:
        (
            spark.readStream.schema(SCHEMA_PEDIDOS)
            .json(str(ent_q))
            .groupBy("categoria")
            .count()
            .writeStream.outputMode("append")
            .option("checkpointLocation", str(pasta_base / "ckpt_q"))
            .format("noop")
            .trigger(availableNow=True)
            .start()
            .awaitTermination()
        )
    except Exception as exc:
        erro_append_sem_wm = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    cenario_pequeno: dict[str, object] | None = None
    if rodar_cenario_pequeno:
        cenario_pequeno = _medir_cenario_incremental(
            spark,
            pasta_base / "cenario_pequeno",
            arquivos_iniciais=40,
            linhas_por_arquivo=3_000,
            rodadas=rodadas,
        )

    cenario_grande = _medir_cenario_incremental(
        spark,
        pasta_base / "cenario_grande",
        arquivos_iniciais=arquivos_iniciais,
        linhas_por_arquivo=linhas_por_arquivo,
        rodadas=rodadas,
    )

    return {
        "erro_sem_schema": erro_sem_schema,
        "erro_append_sem_wm": erro_append_sem_wm,
        "cenario_pequeno": cenario_pequeno,
        **cenario_grande,
    }


def _imprimir_cenario(titulo: str, cen: dict[str, object]) -> None:
    print(titulo)
    print(
        f"   IA (Batch full overwrite)     : lidas={cen['linhas_lidas_ia']} | "
        f"destino={cen['total_final_ia']} | tempos={cen['tempos_ia']} -> mediana {cen['mediana_ia_s']:.3f} s"
    )
    print(
        f"   Auditada (availableNow=True)  : lidas={cen['linhas_lidas_available_now']} | "
        f"destino={cen['total_final_available_now']} | ativa={cen['ativa_apos_available_now']} | "
        f"tempos={cen['tempos_available_now']} -> mediana {cen['mediana_available_now_s']:.3f} s"
    )
    med_ia = float(cen["mediana_ia_s"])
    med_aud = float(cen["mediana_available_now_s"])
    if med_ia < med_aud:
        vencedor = f"lote completo {round(med_aud / max(med_ia, 0.001), 2)}x mais rapido (custo fixo do checkpoint domina)"
    else:
        vencedor = f"availableNow {cen['ganho_x']}x mais rapido"
    print(f"   Reducao leitura={cen['reducao_leitura_x']}x | Vencedor: {vencedor}")


def main() -> None:
    pasta = RAIZ_REPO / "saidas" / "cap15" / "ex05"
    spark = criar_sessao("cap15_ex05_quebre_ia", master="local[2]", particoes_shuffle=2)
    try:
        res = executar_quebras_e_ia(spark, pasta, rodadas=3, rodar_cenario_pequeno=True)
        print("1) Quebre de proposito:")
        print(f"   Sem schema  -> {res['erro_sem_schema']}")
        print(f"   Append s/WM -> {res['erro_append_sem_wm']}")
        peq = res["cenario_pequeno"]
        if isinstance(peq, dict):
            n_p = peq["arquivos_finais"]
            _imprimir_cenario(
                f"2A) Cenario volume pequeno (Full Batch {n_p}/{n_p} vs. availableNow incremental 1/{n_p}):",
                peq,
            )
        n_g = res["arquivos_finais"]
        _imprimir_cenario(
            f"2B) Desconfie da IA — historico acumulado (Full Batch {n_g}/{n_g} vs. availableNow incremental 1/{n_g}):",
            res,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
