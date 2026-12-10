# Dicas progressivas — Capítulo 1

## 🟢 Aquecimento (`recomendar_ferramenta`)
- Se `precisa_cluster` ou `ecossistema_lakehouse` for `True`, ou se `tamanho_gb >= 10.0`, escolha `"pyspark"`.
- Para volumes menores em nó único (`< 1.0` GB pode usar `"pandas"` ou `"duckdb_ou_polars"`; entre `1.0` e `10.0` GB, prefira `"duckdb_ou_polars"`).

## 🟡 Aplicação (`resumir_entregues_pyspark`)
- Encadeie `.filter(F.col("status") == "entregue").groupBy("regiao").agg(F.count("*").alias("qtd_entregues")).orderBy("regiao")`.

## 🔴 Desafio (`diagnosticar_antipadrao_sessao`)
- Abrir `N` sessões paga `N * tempo_subida_s`, enquanto abrir 1 sessão paga `1 * tempo_subida_s`. O desperdício é `(num_arquivos - 1) * tempo_subida_s`.
