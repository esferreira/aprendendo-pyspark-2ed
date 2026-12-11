# Dicas — Capítulo 14

- **Verde:** coloque `.filter(F.col("VL_PATRIM_LIQ") >= limite_patrimonio)` antes de `.join(F.broadcast(df_dim), on="DT_COMPTC", how="inner")`; execute `.collect()` antes de chamar `capturar_plano_executado(df_res)` para que o plano final reflita a execução.
- **Amarelo:** use `F.pmod(F.col(coluna_id), F.lit(num_salts))` na tabela de fatos e `F.explode(F.sequence(F.lit(0), F.lit(num_salts - 1)))` na dimensão para dividir a chave quente em `num_salts` baldes exatos antes do `join` em `[coluna_chave, "_salt"]`.
- **Vermelho:** importe `StorageLevel` de `pyspark` e os helpers `listar_storage` de `capitulos.cap14_viloes_performance.exemplos._comum_cap14`. Lembre-se de usar `unpersist(blocking=True)` em um bloco `try ... finally` para nunca deixar memória presa caso algo falhe.
