# Exercícios — Capítulo 12: Delta Lake: a tabela que lembra

Implemente as três funções em `exercicios_cap12.py` e valide dentro do contêiner Delta do livro:

```powershell
# Roda os testes sobre AS SUAS respostas
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed-delta pytest capitulos/cap12_delta_lake/tests -v

# Compara com o gabarito oficial
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed-delta pytest capitulos/cap12_delta_lake/tests --gabarito -v
```

---

## 🟢 Aquecimento — `gravar_e_auditar_versoes_delta(spark, df_v0, df_v1, pasta_tabela)`
1. Grave `df_v0` em `pasta_tabela` usando `.format("delta").mode("overwrite")`.
2. Grave `df_v1` na mesma pasta usando `.format("delta").mode("append")` (criando a versão `1`).
3. Releia as versões `0` e `1` via `.option("versionAsOf", ...)`, obtenha suas contagens e consulte `DeltaTable.forPath(spark, str(pasta_tabela)).history().count()`.
4. Retorne `{"linhas_v0": int, "linhas_v1": int, "total_versoes": int}`.

---

## 🟡 Aplicação — `executar_merge_idempotente(spark, pasta_tabela, df_lote, coluna_chave)`
1. Carregue `DeltaTable.forPath(spark, str(pasta_tabela))`.
2. Execute `merge` comparando `destino.{coluna_chave} == origem.{coluna_chave}` com `.whenMatchedUpdateAll()` e `.whenNotMatchedInsertAll()`.
3. Confira a contagem atual na tabela e devolva `{"linhas_atuais": int, "versao_mais_recente": int}`.

---

## 🔴 Desafio — `evoluir_schema_e_compactar(spark, pasta_tabela, df_extra)`
1. Acrescente `df_extra` à tabela Delta usando `.option("mergeSchema", "true")` para aceitar colunas novas com segurança.
2. Execute a compactação física (`DeltaTable.forPath(...).optimize().executeCompaction()`).
3. Retorne `{"colunas": list[str], "linhas_totais": int, "arquivos_ativos": int, "removidos_no_optimize": int}`.
