# Dicas — Capítulo 12: Delta Lake: a tabela que lembra

## 🟢 Aquecimento (`gravar_e_auditar_versoes_delta`)
- Para ler uma versão antiga por número, passe `.option("versionAsOf", 0)` logo antes de `.load(str(pasta_tabela))`.
- O histórico completo fica em `DeltaTable.forPath(spark, str(pasta_tabela)).history()`.

## 🟡 Aplicação (`executar_merge_idempotente`)
- A condição do `merge` pode ser escrita como string SQL: `f"destino.{coluna_chave} = origem.{coluna_chave}"`.
- Para descobrir a versão mais recente após o `MERGE`, faça `.history(1).select("version").collect()[0]["version"]`.

## 🔴 Desafio (`evoluir_schema_e_compactar`)
- Sem `.option("mergeSchema", "true")`, o Delta rejeita colunas ausentes no schema original.
- O retorno de `.optimize().executeCompaction()` possui a coluna estruturada `metrics` com o campo `numFilesRemoved`, enquanto `.detail().select("numFiles")` mostra quantos arquivos ativos restaram no snapshot atual.
