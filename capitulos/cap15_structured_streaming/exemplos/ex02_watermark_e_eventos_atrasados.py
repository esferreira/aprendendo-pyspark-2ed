"""Exemplo 2 do Cap. 15: Janelas temporais com watermark, aceitacao de atraso e descarte tardio."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap15_structured_streaming.exemplos._comum_cap15 import (
    SCHEMA_PEDIDOS,
    escrever_lote_json,
    preparar_diretorio_limpo,
    resumir_progressos,
)


def demonstrar_watermark_e_atrasos(
    spark: SparkSession,
    pasta_base: Path,
) -> dict[str, object]:
    """Processa 5 arquivos (1 por micro-lote) com watermark de 10 minutos e mede aceitacao/descarte."""
    preparar_diretorio_limpo(pasta_base)
    entrada = pasta_base / "entrada"
    saida = pasta_base / "saida_janelas"
    checkpoint = pasta_base / "checkpoint"

    # Lote 1: janela [10:00, 10:10) — max event_time=10:08 -> watermark=09:58
    escrever_lote_json(
        entrada,
        "lote_01.json",
        [
            {"id_pedido": "P-101", "cliente": "Ana", "categoria": "Eletronicos", "valor": 100.0, "event_time": "2026-11-10T10:01:00Z"},
            {"id_pedido": "P-102", "cliente": "Bia", "categoria": "Eletronicos", "valor": 200.0, "event_time": "2026-11-10T10:05:00Z"},
            {"id_pedido": "P-103", "cliente": "Caio", "categoria": "Eletronicos", "valor": 150.0, "event_time": "2026-11-10T10:08:00Z"},
        ],
    )
    # Lote 2: avanca relogio para 10:15 (wm=10:05) e traz atrasado de 10:04 (>= 09:58 -> ACEITO!)
    escrever_lote_json(
        entrada,
        "lote_02.json",
        [
            {"id_pedido": "P-104", "cliente": "Duda", "categoria": "Eletronicos", "valor": 300.0, "event_time": "2026-11-10T10:15:00Z"},
            {"id_pedido": "P-105", "cliente": "Edu", "categoria": "Eletronicos", "valor": 50.0, "event_time": "2026-11-10T10:04:00Z"},
        ],
    )
    # Lote 3: avanca para 10:25 -> ao fim do lote, watermark passa a 10:15
    escrever_lote_json(
        entrada,
        "lote_03.json",
        [
            {"id_pedido": "P-106", "cliente": "Fabi", "categoria": "Eletronicos", "valor": 400.0, "event_time": "2026-11-10T10:25:00Z"},
        ],
    )
    # Lote 4: currentBatchWatermark vai a 10:16 -> emite e remove estado de [10:00, 10:10); prev_wm=10:15
    escrever_lote_json(
        entrada,
        "lote_04.json",
        [
            {"id_pedido": "P-107", "cliente": "Gabi", "categoria": "Eletronicos", "valor": 120.0, "event_time": "2026-11-10T10:26:00Z"},
        ],
    )
    # Lote 5: prev_wm=10:16 ja superou [10:00, 10:10)! P-108 (10:02) e DESCARTADO; P-109 (10:35) leva wm a 10:25
    escrever_lote_json(
        entrada,
        "lote_05.json",
        [
            {"id_pedido": "P-108", "cliente": "Guga", "categoria": "Eletronicos", "valor": 999.0, "event_time": "2026-11-10T10:02:00Z"},
            {"id_pedido": "P-109", "cliente": "Hugo", "categoria": "Eletronicos", "valor": 250.0, "event_time": "2026-11-10T10:35:00Z"},
        ],
    )

    df_stream = (
        spark.readStream.schema(SCHEMA_PEDIDOS)
        .option("maxFilesPerTrigger", 1)
        .json(str(entrada))
    )
    df_janelas = (
        df_stream.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "10 minutes"), "categoria")
        .agg(
            F.count("*").alias("qtd_pedidos"),
            F.round(F.sum("valor"), 2).alias("receita"),
        )
        .select(
            F.col("window.start").alias("inicio_janela"),
            F.col("window.end").alias("fim_janela"),
            "categoria",
            "qtd_pedidos",
            "receita",
        )
    )

    q = (
        df_janelas.writeStream.format("parquet")
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .outputMode("append")
        .queryName("cap15_ex02_watermark")
        .start(str(saida))
    )
    q.awaitTermination()

    progressos = resumir_progressos(list(q.recentProgress))
    descartados_total = sum(int(p["numRowsDroppedByWatermark"]) for p in progressos)

    linhas_emitidas = (
        spark.read.parquet(str(saida))
        .orderBy("inicio_janela")
        .collect()
    )
    janelas_resumo = [
        {
            "inicio": r["inicio_janela"].strftime("%H:%M"),
            "fim": r["fim_janela"].strftime("%H:%M"),
            "categoria": r["categoria"],
            "qtd_pedidos": int(r["qtd_pedidos"]),
            "receita": float(r["receita"]),
        }
        for r in linhas_emitidas
    ]

    return {
        "progressos": progressos,
        "total_descartados_watermark": int(descartados_total),
        "janelas_emitidas": janelas_resumo,
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Exemplo 2 Cap. 15: Watermark e atrasos.")
    parser.add_argument("--manter-ui", action="store_true")
    parser.add_argument("--esperar-segundos", type=float, default=0.0)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    pasta = RAIZ_REPO / "saidas" / "cap15" / "ex02"
    spark = criar_sessao("cap15_ex02_watermark", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_watermark_e_atrasos(spark, pasta)
        print("Progresso micro-lote a micro-lote (1 arquivo por lote):")
        for p in res["progressos"]:
            print(
                f"  batch={p['batchId']} | lidas={p['numInputRows']} | "
                f"watermark={p['watermark']} | estado_linhas={p['numRowsTotal']} | "
                f"removidas={p['numRowsRemoved']} | descartadas_wm={p['numRowsDroppedByWatermark']}"
            )
        print(f"Total descartado por watermark: {res['total_descartados_watermark']}")
        print("Janelas consolidadas gravadas em Parquet (append mode):")
        for j in res["janelas_emitidas"]:
            print(f"  [{j['inicio']}, {j['fim']}) | {j['categoria']} | qtd={j['qtd_pedidos']} | receita={j['receita']:.2f}")

        ui_url = (spark.sparkContext.uiWebUrl or "").rstrip("/")
        if args.esperar_segundos > 0 and ui_url:
            print(f"\nSpark UI ativa em {ui_url}/StreamingQuery/ (aguardando {args.esperar_segundos:.0f} s)...", flush=True)
            time.sleep(args.esperar_segundos)
        elif args.manter_ui and ui_url:
            print(f"\nSpark UI ativa em {ui_url}/StreamingQuery/. Pressione Enter para encerrar...", flush=True)
            input()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
