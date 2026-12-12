"""Exemplo 1 do Cap. 15: Tabela infinita incremental e trigger availableNow=True."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap15_structured_streaming.exemplos._comum_cap15 import (
    SCHEMA_PEDIDOS,
    escrever_lote_json,
    listar_arquivos_checkpoint,
    preparar_diretorio_limpo,
)


def demonstrar_tabela_infinita(spark: SparkSession, pasta_base: Path) -> dict[str, object]:
    """Dispara availableNow=True em 3 rodadas usando o mesmo checkpoint e valida leitura incremental."""
    preparar_diretorio_limpo(pasta_base)
    entrada = pasta_base / "entrada"
    saida = pasta_base / "saida_parquet"
    checkpoint = pasta_base / "checkpoint"
    entrada.mkdir(parents=True, exist_ok=True)

    # Rodada 1: 4 pedidos chegam
    escrever_lote_json(
        entrada,
        "lote_01.json",
        [
            {"id_pedido": "P-001", "cliente": "Ana", "categoria": "Eletronicos", "valor": 150.0, "event_time": "2026-11-10T10:01:00Z"},
            {"id_pedido": "P-002", "cliente": "Bruno", "categoria": "Livros", "valor": 80.0, "event_time": "2026-11-10T10:02:00Z"},
            {"id_pedido": "P-003", "cliente": "Carla", "categoria": "Eletronicos", "valor": 220.0, "event_time": "2026-11-10T10:03:00Z"},
            {"id_pedido": "P-004", "cliente": "Diego", "categoria": "Moveis", "valor": 350.0, "event_time": "2026-11-10T10:04:00Z"},
        ],
    )

    def _rodar_available_now() -> tuple[bool, int, list[dict[str, object]]]:
        df_stream = spark.readStream.schema(SCHEMA_PEDIDOS).json(str(entrada))
        df_tratado = df_stream.withColumn("valor_com_frete", F.round(F.col("valor") + 15.0, 2))
        q = (
            df_tratado.writeStream.format("parquet")
            .option("checkpointLocation", str(checkpoint))
            .trigger(availableNow=True)
            .outputMode("append")
            .start(str(saida))
        )
        q.awaitTermination()
        ativa_apos = bool(q.isActive)
        progressos = list(q.recentProgress)
        linhas_lidas = sum(int(p.get("numInputRows", 0) or 0) for p in progressos)
        return ativa_apos, linhas_lidas, progressos

    ativa1, lidas1, _ = _rodar_available_now()
    total1 = spark.read.parquet(str(saida)).count()

    # Rodada 2: mais 3 pedidos chegam na mesma pasta de entrada
    escrever_lote_json(
        entrada,
        "lote_02.json",
        [
            {"id_pedido": "P-005", "cliente": "Eva", "categoria": "Livros", "valor": 95.0, "event_time": "2026-11-10T10:06:00Z"},
            {"id_pedido": "P-006", "cliente": "Fabio", "categoria": "Eletronicos", "valor": 310.0, "event_time": "2026-11-10T10:07:00Z"},
            {"id_pedido": "P-007", "cliente": "Gabi", "categoria": "Moveis", "valor": 190.0, "event_time": "2026-11-10T10:09:00Z"},
        ],
    )
    ativa2, lidas2, _ = _rodar_available_now()
    df_dest2 = spark.read.parquet(str(saida))
    total2 = df_dest2.count()
    soma_valores = float(df_dest2.agg(F.round(F.sum("valor"), 2)).collect()[0][0] or 0.0)

    # Rodada 3: nenhum arquivo novo -> zero linhas processadas
    ativa3, lidas3, _ = _rodar_available_now()
    total3 = spark.read.parquet(str(saida)).count()

    arvore_ckpt = listar_arquivos_checkpoint(checkpoint)
    return {
        "ativa_apos_execucao": ativa1 or ativa2 or ativa3,
        "rodada1_input_rows": int(lidas1),
        "rodada1_total_destino": int(total1),
        "rodada2_input_rows": int(lidas2),
        "rodada2_total_destino": int(total2),
        "rodada3_input_rows": int(lidas3),
        "rodada3_total_destino": int(total3),
        "soma_valores_destino": soma_valores,
        "checkpoint_arvore": arvore_ckpt,
    }


def main() -> None:
    pasta = RAIZ_REPO / "saidas" / "cap15" / "ex01"
    spark = criar_sessao("cap15_ex01_available_now", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_tabela_infinita(spark, pasta)
        print(f"Query ainda ativa apos awaitTermination()?: {res['ativa_apos_execucao']}")
        print(f"Execucao 1 (lote_01.json) : lidas={res['rodada1_input_rows']} | destino={res['rodada1_total_destino']}")
        print(f"Execucao 2 (lote_02.json) : lidas={res['rodada2_input_rows']} | destino={res['rodada2_total_destino']} | soma={res['soma_valores_destino']}")
        print(f"Execucao 3 (pasta vazia)  : lidas={res['rodada3_input_rows']} | destino={res['rodada3_total_destino']}")
        ckpt = res["checkpoint_arvore"]
        print(f"Arquivos de checkpoint -> raiz={ckpt['raiz']} | offsets={ckpt['offsets']} | commits={ckpt['commits']} | sources={ckpt['sources']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
