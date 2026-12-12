# Discussao — Capitulo 19 (Projeto integrador: arquitetura medalhao ponta a ponta)

## 1. Por que separar Bronze, Prata + Quarentena e Ouro
- **Bronze imutavel com linhagem**: guarda o payload bruto sem tipagem rigida junto de `_lote_id`, `_origem` e `_ingerido_em`. Qualquer regra alterada na Prata permite reprocessar o historico inteiro a partir da Bronze.
- **Prata + Quarentena em vez de descartes silenciosos**: com `try_cast` sob modo ANSI, erros de conversao (`"ERRO_VALOR"`) viram `NULL` controlados, e o `left` join com `F.broadcast(df_clientes)` impede que clientes inexistentes desaparecam sem rastro como aconteceria em um `inner` join.
- **Reconciliacao contabil obrigatoria**: todo lote verifica `n_bronze == n_duplicatas + n_prata + n_quarentena` e emite log JSON estruturado.

## 2. Deduplicacao deterministica vs. `dropDuplicates`
- `dropDuplicates(["id_pedido"])` escolhe arbitrariamente a primeira linha encontrada em cada particao.
- `Window.partitionBy("id_pedido").orderBy(F.desc("ts_atualizacao"), F.desc("id_evento"))` com `row_number() == 1` garante que a atualizacao mais recente prevaleca sempre, independentemente da ordem de leitura dos arquivos.

## 3. Evolucao para Delta Lake e Databricks Lakeflow
- Neste projeto aberto em Spark `4.3.0`, persistimos cada camada em Parquet particionado (`_lote_id` na Bronze/Quarentena; `ano_mes` na Prata/Ouro).
- No ambiente transacional Delta Lake (Cap. 12) ou no Unity Catalog / Lakeflow Spark Declarative Pipelines (Cap. 16), a promocao da Prata e Ouro passa a usar `MERGE INTO` idempotente e expectativas declarativas (`@dp.expect_or_drop` / `@dp.table`) sobre o mesmo nucleo de regras puras.
