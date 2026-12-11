# Discussão — Capítulo 11: Formatos e fontes de dados

## Resumo dos aprendizados executados
1. **Linha vs. Coluna:** CSV e JSON repetem texto, nomes de campos e caracteres delimitadores linha por linha. Parquet (`snappy` padrão e `zstd`) e ORC armazenam por coluna, compactam muito melhor e trazem metadados de *min/max* por *row group*.
2. **Poda dupla no Parquet (`ReadSchema` + `PushedFilters`):** ao selecionar poucas colunas e filtrar colunas numéricas/texto simples, o Spark lê apenas as colunas pedidas e empurra filtros simples para o leitor Parquet pular *row groups* inteiros.
3. **`partitionBy` exige baixa cardinalidade:** particionar por data (`DT_COMPTC`) gera poucas pastas bem aproveitadas com **`PartitionFilters`** (*partition pruning*). Particionar por CNPJ cria explosão de diretórios e *small files*.
4. **`repartition` × `coalesce` × `maxRecordsPerFile`:** `coalesce(1)` reduz arquivos sem shuffle; `repartition(1, "DT_COMPTC")` evita múltiplos arquivos pequenos dentro de cada pasta de partição; `maxRecordsPerFile` impede arquivos gigantes sem precisar calcular frações na mão.
5. **JDBC paralelo vs. sequencial:** sem `partitionColumn`, `spark.read.format("jdbc")` abre uma única conexão e puxa tudo em 1 partição. Definir `partitionColumn`, `lowerBound`, `upperBound` e `numPartitions` paralela em faixas, enquanto `option("query", ...)` delega agregações diretamente ao banco (mas é incompatível com `dbtable`).
