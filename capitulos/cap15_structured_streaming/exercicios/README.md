# Exercícios do Capítulo 15 — Structured Streaming e dados em movimento

Implemente as três funções em `exercicios_cap15.py` e valide no Docker com:
`docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed uv run --no-sync pytest capitulos/cap15_structured_streaming/tests -v`

1. 🟢 **Verde — `ingerir_incremental_available_now(spark, pasta_entrada, pasta_saida, pasta_checkpoint)`:**  
   Leia arquivos JSON com `SCHEMA_PEDIDOS`, adicione a coluna `valor_liquido = F.round(F.col("valor") * 0.9, 2)`, grave em Parquet usando `.option("checkpointLocation", str(pasta_checkpoint))`, `.trigger(availableNow=True)` e `.outputMode("append")`, aguarde com `.awaitTermination()` e devolva `{"input_rows": ..., "total_destino": ..., "ativa": q.isActive}`.

2. 🟡 **Amarelo — `agregar_janelas_com_watermark(spark, pasta_entrada, pasta_saida, pasta_checkpoint)`:**  
   Processe micro-lotes (`maxFilesPerTrigger=1`) aplicando `.withWatermark("event_time", "10 minutes")`, agrupe por `F.window("event_time", "10 minutes")` e `"categoria"` contando `qtd_pedidos = F.count("*")` e `receita = F.round(F.sum("valor"), 2)`, projete `inicio_janela = window.start` e `fim_janela = window.end`, e grave em Parquet usando `outputMode("append")` e `trigger(availableNow=True)`. Devolva o DataFrame lido do Parquet ordenado por `inicio_janela, categoria` e a soma de `numRowsDroppedByWatermark`.

3. 🔴 **Vermelho — `deduplicar_e_persistir_stream(spark, pasta_entrada, pasta_saida, pasta_checkpoint)`:**  
   Leia o stream com `SCHEMA_PEDIDOS`, aplique `.withWatermark("event_time", "15 minutes")` seguido de `.dropDuplicatesWithinWatermark(["id_pedido"])`, grave em Parquet (`trigger(availableNow=True)`, `outputMode("append")`, mesmo `checkpointLocation`) e devolva a lista ordenada de `id_pedido` distintos no destino e a contagem total de linhas gravadas.
