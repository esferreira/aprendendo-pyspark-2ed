# Exercícios — Capítulo 11: Formatos e fontes de dados

Resolva em `exercicios_cap11.py` e valide dentro do **Docker do livro** (a partir de `C:\aprendendo_pyspark\aprendendo-pyspark-2ed`):

```powershell
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed uv run --no-sync pytest capitulos/cap11_formatos_e_fontes/tests -v
```

*(Observação: ao rodar `uv run pytest` no Windows nativo sem `HADOOP_HOME`, os testes de gravação em disco são pulados automaticamente com instrução para usar o Docker.)*

---

## 🟢 Aquecimento — Salvar e ler Parquet com poda de colunas e filtros
Implemente `salvar_e_ler_parquet_com_poda(spark, df, pasta_saida, patrimonio_minimo)`:
- Grave `df` em `pasta_saida` usando `.write.mode("overwrite").option("compression", "snappy").parquet(...)`.
- Em seguida, releia a pasta com `spark.read.parquet(...)`, selecione apenas as colunas `"CNPJ_FUNDO_CLASSE"` e `"VL_PATRIM_LIQ"` e filtre `VL_PATRIM_LIQ >= patrimonio_minimo`.
- Ordene o resultado por `"CNPJ_FUNDO_CLASSE"` e `"VL_PATRIM_LIQ"`.
- Retorne uma tupla `(df_filtrado, plano_fisico_str)` usando `plano_fisico(df_filtrado)` de `aprendendo_pyspark.diagnostico`.

## 🟡 Aplicação — Particionamento controlado por `maxRecordsPerFile`
Implemente `gravar_particionado_controlado(df, pasta_saida, coluna_particao, max_registros_por_arquivo)`:
- Verifique se `coluna_particao` existe em `df.columns`; se não existir, lance `ValueError`.
- Reorganize os dados com `df.repartition(1, coluna_particao)` e grave em Parquet com `mode("overwrite")`, `option("maxRecordsPerFile", max_registros_por_arquivo)` e `partitionBy(coluna_particao)`.
- Conte os diretórios de partição diretos dentro de `pasta_saida` e todos os arquivos `.parquet` gerados, retornando:
  `{"pastas_particao": int, "arquivos_parquet": int}`.

## 🔴 Desafio — Diagnosticar e compactar *small files* preservando linhas
Implemente `diagnosticar_e_compactar_small_files(spark, pasta_origem, pasta_destino, num_arquivos_alvo=1)`:
- Inspecione `pasta_origem`: conte os arquivos `*.parquet` e calcule a média de tamanho em KB (`kb_medio_antes`, arredondado para 1 casa decimal).
- Leia `pasta_origem` com `spark.read.parquet(...)`, conte `linhas_antes`, compacte com `.coalesce(num_arquivos_alvo)` e grave em `pasta_destino` com `mode("overwrite")`.
- Releia `pasta_destino` para confirmar `linhas_depois`, conte os novos arquivos `*.parquet` (`arquivos_depois`) e calcule `kb_medio_depois` (arredondado para 1 casa).
- Retorne o dicionário exato:
  `{"arquivos_antes": int, "arquivos_depois": int, "linhas_antes": int, "linhas_depois": int, "kb_medio_antes": float, "kb_medio_depois": float}`.
