# Exercícios do Capítulo 14 — Os vilões da performance

Implemente as três funções em `exercicios_cap14.py` e valide com `uv run pytest capitulos/cap14_viloes_performance/tests -v`.

1. 🟢 **Verde — `evitar_shuffle_com_broadcast(df_fatos, df_dim, limite_patrimonio)`:**  
   Filtre `VL_PATRIM_LIQ >= limite_patrimonio` **antes** do `join`, aplique `F.broadcast(df_dim)` na chave `"DT_COMPTC"`, agregue por `"DT_COMPTC"` (`qtd` = `count("*")`, `soma_pl` = `round(sum("VL_PATRIM_LIQ"), 2)`), ordene por `"DT_COMPTC"`, colete as linhas e devolva `{"df": df_res, "linhas": linhas, "plano": capturar_plano_executado(df_res)}` contendo `BroadcastHashJoin`.

2. 🟡 **Amarelo — `join_com_salting(df_fatos, df_dim, coluna_chave, coluna_id, num_salts=8)`:**  
   Mitigue o *data skew* em um `join` quando *broadcast* e AQE não estão disponíveis: crie `_salt = F.pmod(F.col(coluna_id), F.lit(num_salts))` em `df_fatos`, replique cada linha de `df_dim` em `num_salts` cópias com `F.explode(F.sequence(F.lit(0), F.lit(num_salts - 1)))`, faça o `join` em `[coluna_chave, "_salt"]`, descarte `_salt` e devolva o resultado agregado por `coluna_chave` (`qtd` = `count("*")`, `soma_valor` = `round(sum("valor"), 2)`) ordenado por `coluna_chave`.

3. 🔴 **Vermelho — `auditar_cache_e_liberar(spark, df)`:**  
   Marque `df.persist(StorageLevel.MEMORY_AND_DISK)`, consulte `listar_storage(spark)` **antes** da ação (`rdds_antes`), execute `count()` e `round(sum("VL_PATRIM_LIQ"), 2)`, consulte novamente a memória em uso (`memoria_ativa_bytes` e `rdds_ativo`), chame `unpersist(blocking=True)` e confirme `memoria_apos_unpersist_bytes == 0`. Devolva o dicionário com essas chaves e `storage_level`.
