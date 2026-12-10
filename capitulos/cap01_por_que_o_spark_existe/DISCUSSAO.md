# Discussão — Seção 🧠 "Pare e pense" (Capítulo 1)

### 1. Se Polars e DuckDB foram mais rápidos que o PySpark em 1,56 milhão de linhas no meu laptop, por que empresas investem em Spark?
Porque bancos vetoriais em nó único dependem da memória e da CPU de **uma única máquina**. Quando os dados passam a centenas de GB ou TB, ou quando dezenas de pipelines concorrentes precisam ler e gravar tabelas governadas distribuídas em um *data lakehouse* (Parquet/Delta no S3/ADLS/Unity Catalog), uma única máquina esgota RAM ou leva horas — e o Spark distribui o trabalho horizontalmente em dezenas de nós usando o mesmo código de `DataFrame`.

### 2. Um colega afirma que "todo projeto novo de dados deve nascer já em PySpark para aguentar o crescimento futuro". Onde esse argumento falha?
Otimização prematura cobra custo real todo dia: subir JVM, lidar com particionamento, *shuffle*, dependências Java e testes mais lentos para um arquivo de 80 MB que vai continuar crescendo 10 MB por mês atrasa entregas e aumenta custo de nuvem. Migrar código SQL ou de DataFrame limpo quando o volume realmente pedir escala é muito mais barato do que manter infraestrutura distribuída ociosa para dados pequenos.
