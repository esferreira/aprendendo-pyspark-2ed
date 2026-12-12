# Discussao — Capitulo 20 (O teste tecnico e o proximo passo)

## 1. O metodo dos 5 passos em voz alta
Antes de digitar qualquer linha em uma entrevista ou teste tecnico de PySpark:
1. **Esquema e tipos:** quais colunas existem, se dinheiro usa `DecimalType`, datas sao `TimestampType` ou string.
2. **Nulidade e ANSI:** como `NULL` e valores malformados se comportam (`try_cast`, `try_divide`, `eqNullSafe` vs `==`).
3. **Cardinalidade (1:1 vs 1:N):** o *join* pode multiplicar linhas? Existe duplicidade na tabela de lookup?
4. **Movimento de dados (*shuffle*):** ha chave para `partitionBy`? Uma tabela pequena cabe em `F.broadcast(...)`?
5. **Teste de borda:** empate exato (`dense_rank` vs `row_number`), fronteira fechada (`30` vs `31` minutos), grupo com `1` unico registro ou chave `NULL`.

## 2. Certificacoes oficiais da Databricks (verificadas em 12/12/2026)
- **Databricks Certified Associate Developer for Apache Spark**: `45` questoes em `90` minutos (`$200`, ingles, validade de 2 anos) — foco em DataFrame API (`30%`), Arquitetura Spark (`20%`), Spark SQL (`20%`), Troubleshooting/Tuning (`10%`), Structured Streaming (`10%`), Spark Connect (`5%`) e pandas API on Spark (`5%`).
- **Databricks Certified Data Engineer Associate**: `45` questoes em `90` minutos (`$200`, disponivel tambem em Portugues BR) — foco em Plataforma (`6%`), Ingestao (`21%`), Transformacao/Modelagem (`22%`), Lakeflow Jobs (`16%`), CI/CD (`10%`), Troubleshooting/Otimizacao (`10%`) e Governanca/Seguranca (`15%`).
- **Databricks Certified Data Engineer Professional**: `60` questoes em `120` minutos (`$200`, disponivel tambem em Portugues BR).
