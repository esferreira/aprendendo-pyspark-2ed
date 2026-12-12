# Discussao — Capitulo 19 (Projeto integrador: arquitetura medalhao ponta a ponta)

## 1. Por que separar Bronze, Prata + Quarentena e Ouro
- **Bronze imutavel com linhagem**: guarda o payload bruto sem tipagem rigida junto de `_lote_id`, `_origem` e `_ingerido_em` (neste projeto, timestamp fixo para reprodutibilidade; em producao, `F.current_timestamp()`). Qualquer regra alterada na Prata permite reprocessar o historico inteiro a partir da Bronze.
- **Prata + Quarentena com `DecimalType(18, 2)`**: dinheiro nunca deve usar `DoubleType` (Cap. 5). `try_cast(... AS DECIMAL(18, 2))` sob modo ANSI transforma entradas malformadas (`"ERRO_VALOR"`) em `NULL` controlados, e o `left` join com `F.broadcast(df_clientes)` impede que clientes inexistentes desaparecam sem rastro como aconteceria em um `inner` join.
- **Reconciliacao e bloqueio por taxa de rejeicao**: `n_dedup == n_prata + n_quarentena` detecta perdas silenciosas (ex.: `inner` join) ou inflacao de linhas (*fan-out* de join) com `AssertionError`, e `taxa_rejeicao > max_taxa_rejeicao` bloqueia a publicacao da Ouro com `ValueError`.

## 2. Deduplicacao deterministica vs. `dropDuplicates`
- `dropDuplicates(["id_pedido"])` escolhe arbitrariamente a primeira linha encontrada em cada particao.
- `Window.partitionBy("id_pedido").orderBy(F.desc("ts_atualizacao"), F.desc("id_evento"))` com `row_number() == 1` garante que a atualizacao mais recente prevaleca sempre, independentemente da ordem de leitura dos arquivos.

## 3. Evolucao para Delta Lake e Databricks Lakeflow
- Neste projeto aberto em Spark `4.3.0`, persistimos cada camada em Parquet particionado (`_lote_id` na Bronze/Quarentena; `ano_mes` na Prata/Ouro). O ganho de consulta da Ouro (`ex04`) vem principalmente de evitar recomputar a Bronze inteira; `PartitionFilters` no plano aparece como evidencia complementar da poda de diretorios.
- Recursos transacionais como Delta Lake `MERGE INTO` / `DESCRIBE HISTORY` (executados na pratica no Cap. 12) e Lakeflow Declarative Pipelines / Unity Catalog (Cap. 16) aplicam o mesmo nucleo de regras puras em producao, mas **nao sao executados neste capitulo**.
