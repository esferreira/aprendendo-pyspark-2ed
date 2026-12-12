# Dicas — Capítulo 15

- **Verde:** use `q = df.writeStream.format("parquet").option("checkpointLocation", str(pasta_checkpoint)).trigger(availableNow=True).outputMode("append").start(str(pasta_saida))`, chame `q.awaitTermination()` e some `p.get("numInputRows", 0)` em `q.recentProgress`.
- **Amarelo:** em `outputMode("append")` sobre janelas temporais, o Spark exige `withWatermark("event_time", "10 minutes")` **antes** do `groupBy(F.window("event_time", "10 minutes"), "categoria")`. Consulte `resumir_progressos(list(q.recentProgress))` em `_comum_cap15.py` para somar `numRowsDroppedByWatermark`.
- **Vermelho:** aplique `.withWatermark("event_time", "15 minutes").dropDuplicatesWithinWatermark(["id_pedido"])` antes de iniciar a escrita com `checkpointLocation` constante entre chamadas.
