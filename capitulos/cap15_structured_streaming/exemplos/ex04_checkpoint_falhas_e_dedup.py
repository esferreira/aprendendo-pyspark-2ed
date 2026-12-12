"""Exemplo 4 do Cap. 15: Recuperacao via checkpoint vs. duplicacao ao apagar o checkpoint + dedup."""

from __future__ import annotations

from pathlib import Path
import sys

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


def demonstrar_checkpoint_e_deduplicacao(
    spark: SparkSession,
    pasta_base: Path,
) -> dict[str, object]:
    """Compara reaproveitamento de checkpoint + dedup por watermark vs. reiniciar sem checkpoint."""
    preparar_diretorio_limpo(pasta_base)
    entrada = pasta_base / "entrada"
    saida_segura = pasta_base / "saida_com_checkpoint"
    ckpt_seguro = pasta_base / "ckpt_seguro"

    # Lote 1: P-001, P-002, P-003
    escrever_lote_json(
        entrada,
        "lote_01.json",
        [
            {"id_pedido": "P-001", "cliente": "Ana", "categoria": "Eletronicos", "valor": 100.0, "event_time": "2026-11-10T10:01:00Z"},
            {"id_pedido": "P-002", "cliente": "Bia", "categoria": "Livros", "valor": 80.0, "event_time": "2026-11-10T10:02:00Z"},
            {"id_pedido": "P-003", "cliente": "Caio", "categoria": "Moveis", "valor": 250.0, "event_time": "2026-11-10T10:04:00Z"},
        ],
    )

    def _rodar_fluxo_dedup(destino: Path, ckpt: Path) -> None:
        def _gravar_lote(df_b, _batch_id: int) -> None:
            df_b.write.mode("append").parquet(str(destino))

        df_s = (
            spark.readStream.schema(SCHEMA_PEDIDOS)
            .json(str(entrada))
            .withWatermark("event_time", "15 minutes")
            .dropDuplicatesWithinWatermark(["id_pedido"])
        )
        q = (
            df_s.writeStream.option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .outputMode("append")
            .foreachBatch(_gravar_lote)
            .start()
        )
        q.awaitTermination()

    _rodar_fluxo_dedup(saida_segura, ckpt_seguro)
    qtd_lote1 = spark.read.parquet(str(saida_segura)).count()

    # Lote 2 traz P-002 DUPLICADO (reentrega da fonte) + P-004 e P-005
    escrever_lote_json(
        entrada,
        "lote_02.json",
        [
            {"id_pedido": "P-002", "cliente": "Bia", "categoria": "Livros", "valor": 80.0, "event_time": "2026-11-10T10:06:00Z"},
            {"id_pedido": "P-004", "cliente": "Duda", "categoria": "Eletronicos", "valor": 190.0, "event_time": "2026-11-10T10:08:00Z"},
            {"id_pedido": "P-005", "cliente": "Edu", "categoria": "Livros", "valor": 60.0, "event_time": "2026-11-10T10:11:00Z"},
        ],
    )
    _rodar_fluxo_dedup(saida_segura, ckpt_seguro)
    df_final_seguro = spark.read.parquet(str(saida_segura))
    qtd_final_com_ckpt = df_final_seguro.count()
    ids_unicos_seguro = sorted(r["id_pedido"] for r in df_final_seguro.select("id_pedido").collect())

    # Contraprova: simular quem apagou/trocou checkpoint apontando para a mesma pasta de destino ja populada
    saida_sem_ckpt = pasta_base / "saida_checkpoint_trocado"
    _rodar_fluxo_dedup(saida_sem_ckpt, pasta_base / "ckpt_a")
    # Troca para ckpt_b vazio no mesmo destino: reprocessa os 2 arquivos e duplica os 5 pedidos -> 10!
    _rodar_fluxo_dedup(saida_sem_ckpt, pasta_base / "ckpt_b")
    qtd_checkpoint_trocado = spark.read.parquet(str(saida_sem_ckpt)).count()

    return {
        "qtd_apos_lote1": int(qtd_lote1),
        "qtd_final_mesmo_checkpoint": int(qtd_final_com_ckpt),
        "ids_unicos_seguro": ids_unicos_seguro,
        "qtd_apos_trocar_checkpoint": int(qtd_checkpoint_trocado),
    }


def main() -> None:
    pasta = RAIZ_REPO / "saidas" / "cap15" / "ex04"
    spark = criar_sessao("cap15_ex04_checkpoint_dedup", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_checkpoint_e_deduplicacao(spark, pasta)
        print(f"Apos lote 1 (3 pedidos)                          : {res['qtd_apos_lote1']} registros no Parquet")
        print(f"Apos lote 2 c/ P-002 duplicado (mesmo checkpoint): {res['qtd_final_mesmo_checkpoint']} registros | ids={res['ids_unicos_seguro']}")
        print(f"Contraprova trocando checkpoint no mesmo destino : {res['qtd_apos_trocar_checkpoint']} registros (duplicacao!)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
