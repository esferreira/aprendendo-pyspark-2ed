# Dicas — Capitulo 19 (Projeto integrador medalhao)

## 🟢 Aquecimento (`deduplicar_pedidos_mais_recentes`)
- Nunca use `df_bronze.dropDuplicates(["id_pedido"])`, porque ele nao garante qual registro entre as particoes sera preservado.
- Construa `Window.partitionBy("id_pedido").orderBy(F.desc("ts_atualizacao"), F.desc("id_evento"))`, aplique `F.row_number().over(janela)`, filtre `== 1` e remova a coluna temporaria.

## 🟡 Aplicacao (`separar_prata_e_quarentena`)
- `F.expr("try_cast(qtd_str AS INT)")` e `F.expr("try_cast(valor_unit_str AS DECIMAL(18, 2))")` retornam `NULL` em strings invalidas (`"ERRO_VALOR"`) mesmo com ANSI ligado no Spark `4.3.0`, preservando exatidao monetaria.
- Faça `left` join com `F.broadcast(df_clientes)` antes de classificar `motivo_rejeicao`, garantindo que `CLI-9999` receba `"CLIENTE_INEXISTENTE"` na Quarentena em vez de sumir com `inner` join.

## 🔴 Desafio (`executar_medalhao_ponta_a_ponta`)
- Cache `df_bronze` e `df_dedup` em memoria apenas durante a execucao das contagens e chame `.unpersist()` em blocos `finally` (ou confie nas funcoes prontas em `_medalhao_core.py`).
- Lembre de chamar `reconciliar_e_registrar_lote(..., cfg, logger)` para validar o balanco contabil `n_bronze == n_duplicatas + n_prata + n_quarentena` e emitir o log JSON estruturado.
