# Dicas progressivas — Capítulo 4

## 🟢 Aquecimento (`ler_pedidos_com_schema`)
- Crie `T.StructType([T.StructField(...), ...])` e passe via `.schema(esquema)` antes do `.csv(str(caminho_csv))`.

## 🟡 Aplicação (`limpar_ceps_e_valores`)
- Use `F.when(F.trim(F.col("categoria")).isin("", "N/A"), F.lit(None)).otherwise(F.col("categoria"))` e depois `.na.fill({"categoria": "Nao informado"})`.

## 🔴 Desafio (`separar_validos_e_corrompidos`)
- Passe `.option("header", True).option("sep", ";").option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record").schema(esquema_com_corrupt)`.
- O Spark não permite consultar *apenas* `_corrupt_record` direto de um arquivo CSV sem antes materializar/cachear (`UNSUPPORTED_FEATURE.QUERY_ONLY_CORRUPT_RECORD_COLUMN`). Faça `.cache()` no `DataFrame` (com `df.unpersist()` ao final) antes de contar `isNull()` vs `isNotNull()`.
