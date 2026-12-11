# Dicas — Capítulo 11

## 🟢 Aquecimento (`salvar_e_ler_parquet_com_poda`)
- Use `Path(pasta_saida)` convertendo para `str(pasta_saida)` nas chamadas `.parquet(...)`.
- Ordem recomendada na releitura: `spark.read.parquet(str(pasta_saida)).select("CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ").filter(F.col("VL_PATRIM_LIQ") >= patrimonio_minimo).orderBy("CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ")`.
- Capture o plano com `from aprendendo_pyspark.diagnostico import plano_fisico` — ele já usa `df.explain()` sem tocar `_jdf`.

## 🟡 Aplicação (`gravar_particionado_controlado`)
- Valide antes de gravar: `if coluna_particao not in df.columns: raise ValueError(...)`.
- Encadeie `(df.repartition(1, coluna_particao).write.mode("overwrite").option("maxRecordsPerFile", max_registros_por_arquivo).partitionBy(coluna_particao).parquet(str(destino)))`.
- Para contar pastas de partição diretas: `[p for p in destino.iterdir() if p.is_dir()]` e arquivos: `list(destino.rglob("*.parquet"))`.

## 🔴 Desafio (`diagnosticar_e_compactar_small_files`)
- Crie uma função auxiliar local para listar `*.parquet` e retornar `(quantidade, round(total_bytes / len(arqs) / 1024, 1))` quando houver arquivos.
- Depois de gravar com `coalesce(num_arquivos_alvo)`, chame `spark.read.parquet(str(pasta_destino)).count()` para confirmar na prática que nenhuma linha se perdeu na compactação.
