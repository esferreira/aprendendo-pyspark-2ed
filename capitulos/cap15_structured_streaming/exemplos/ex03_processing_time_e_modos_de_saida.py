"""Exemplo 3 do Cap. 15: trigger(processingTime=...) vs. modos complete, update e erro do append."""

from __future__ import annotations

from pathlib import Path
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap15_structured_streaming.exemplos._comum_cap15 import (
    SCHEMA_PEDIDOS,
    escrever_lote_json,
    preparar_diretorio_limpo,
)


def demonstrar_triggers_e_modos(spark: SparkSession, pasta_base: Path) -> dict[str, object]:
    """Demonstra processingTime continuo e diferenca entre outputMode complete, update e append."""
    preparar_diretorio_limpo(pasta_base)

    # Parte A: stream vivo com processingTime='1 second' recebendo 2 arquivos em sequencia
    ent_pt = pasta_base / "entrada_pt"
    ckpt_pt = pasta_base / "ckpt_pt"
    ent_pt.mkdir(parents=True, exist_ok=True)
    lotes_pt: list[tuple[int, int]] = []

    def _capturar_pt(df_batch: DataFrame, batch_id: int) -> None:
        qtd = df_batch.count()
        if qtd > 0:
            lotes_pt.append((int(batch_id), int(qtd)))

    df_pt = spark.readStream.schema(SCHEMA_PEDIDOS).json(str(ent_pt))
    q_pt = (
        df_pt.writeStream.trigger(processingTime="1 second")
        .option("checkpointLocation", str(ckpt_pt))
        .foreachBatch(_capturar_pt)
        .start()
    )
    try:
        escrever_lote_json(
            ent_pt,
            "pt_01.json",
            [
                {"id_pedido": "PT-1", "cliente": "Ana", "categoria": "Eletronicos", "valor": 100.0, "event_time": "2026-11-10T10:01:00Z"},
                {"id_pedido": "PT-2", "cliente": "Bia", "categoria": "Livros", "valor": 50.0, "event_time": "2026-11-10T10:02:00Z"},
                {"id_pedido": "PT-3", "cliente": "Caio", "categoria": "Livros", "valor": 70.0, "event_time": "2026-11-10T10:03:00Z"},
            ],
        )
        t_lim = time.monotonic() + 30.0
        while sum(q for _, q in lotes_pt) < 3 and time.monotonic() < t_lim:
            time.sleep(0.5)

        escrever_lote_json(
            ent_pt,
            "pt_02.json",
            [
                {"id_pedido": "PT-4", "cliente": "Duda", "categoria": "Moveis", "valor": 300.0, "event_time": "2026-11-10T10:04:00Z"},
                {"id_pedido": "PT-5", "cliente": "Edu", "categoria": "Eletronicos", "valor": 200.0, "event_time": "2026-11-10T10:05:00Z"},
            ],
        )
        t_lim = time.monotonic() + 30.0
        while sum(q for _, q in lotes_pt) < 5 and time.monotonic() < t_lim:
            time.sleep(0.5)
    finally:
        q_pt.stop()

    # Parte B: complete vs update sobre 2 arquivos (Livros so no lote 1; Moveis so no lote 2; Eletronicos em ambos)
    ent_modos = pasta_base / "entrada_modos"
    escrever_lote_json(
        ent_modos,
        "m_01.json",
        [
            {"id_pedido": "M-1", "cliente": "Ana", "categoria": "Eletronicos", "valor": 100.0, "event_time": "2026-11-10T10:01:00Z"},
            {"id_pedido": "M-2", "cliente": "Bia", "categoria": "Livros", "valor": 60.0, "event_time": "2026-11-10T10:02:00Z"},
        ],
    )
    escrever_lote_json(
        ent_modos,
        "m_02.json",
        [
            {"id_pedido": "M-3", "cliente": "Caio", "categoria": "Eletronicos", "valor": 150.0, "event_time": "2026-11-10T10:03:00Z"},
            {"id_pedido": "M-4", "cliente": "Duda", "categoria": "Moveis", "valor": 400.0, "event_time": "2026-11-10T10:04:00Z"},
        ],
    )

    saidas_por_modo: dict[str, list[dict[str, object]]] = {}
    for modo in ("complete", "update"):
        ckpt_m = pasta_base / f"ckpt_{modo}"
        lotes_modo: list[dict[str, object]] = []

        def _gravar_modo(df_b: DataFrame, b_id: int, alvo: list[dict[str, object]] = lotes_modo) -> None:
            linhas = [
                {"categoria": r["categoria"], "qtd": int(r["qtd"]), "soma": float(r["soma"])}
                for r in df_b.orderBy("categoria").collect()
            ]
            alvo.append({"batch_id": int(b_id), "linhas": linhas})

        df_agg = (
            spark.readStream.schema(SCHEMA_PEDIDOS)
            .option("maxFilesPerTrigger", 1)
            .json(str(ent_modos))
            .groupBy("categoria")
            .agg(F.count("*").alias("qtd"), F.round(F.sum("valor"), 2).alias("soma"))
        )
        qm = (
            df_agg.writeStream.outputMode(modo)
            .option("checkpointLocation", str(ckpt_m))
            .trigger(availableNow=True)
            .foreachBatch(_gravar_modo)
            .start()
        )
        qm.awaitTermination()
        saidas_por_modo[modo] = lotes_modo

    # Verifica recusa do append em agregacao sem watermark
    erro_append = ""
    try:
        df_err = (
            spark.readStream.schema(SCHEMA_PEDIDOS)
            .json(str(ent_modos))
            .groupBy("categoria")
            .count()
        )
        df_err.writeStream.outputMode("append").option("checkpointLocation", str(pasta_base / "ckpt_err")).format("noop").trigger(availableNow=True).start().awaitTermination()
    except Exception as exc:
        erro_append = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    return {
        "processing_time_lotes": lotes_pt,
        "processing_time_total": sum(q for _, q in lotes_pt),
        "modos_complete": saidas_por_modo["complete"],
        "modos_update": saidas_por_modo["update"],
        "erro_append_sem_watermark": erro_append,
    }


def main() -> None:
    pasta = RAIZ_REPO / "saidas" / "cap15" / "ex03"
    spark = criar_sessao("cap15_ex03_triggers_modos", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_triggers_e_modos(spark, pasta)
        print(f"Parte A — processingTime='1 second': lotes={res['processing_time_lotes']} | total={res['processing_time_total']}")
        print("Parte B — outputMode='complete' (reemite toda a tabela agregada a cada lote):")
        for b in res["modos_complete"]:
            print(f"  batch={b['batch_id']} -> {b['linhas']}")
        print("Parte B — outputMode='update' (emite apenas chaves alteradas no lote):")
        for b in res["modos_update"]:
            print(f"  batch={b['batch_id']} -> {b['linhas']}")
        print(f"Recusa do Spark ao tentar append sem watermark:\n  {res['erro_append_sem_watermark']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
