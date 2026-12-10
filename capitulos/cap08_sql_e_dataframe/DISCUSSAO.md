# Discussão — Seção 🧠 "Pare e pense" (Capítulo 8)

### 1. Se um time escreve em Spark SQL e outro escreve com `DataFrame` API, qual dos dois executa mais rápido nos executores?
Nenhum dos dois tem vantagem estrutural: **ambos são compilados pelo mesmo otimizador Catalyst para o mesmo plano físico** em bytecode JVM antes de ir para os executores. A escolha entre SQL e DataFrame depende de legibilidade, reuso em funções Python testáveis e composição dinâmica.

### 2. Por que montar SQL com `f"... WHERE regiao = '{var}'"` é arriscado mesmo em scripts internos de engenharia de dados?
Além da vulnerabilidade clássica de **SQL injection** quando uma entrada vem de API, formulário ou arquivo externo, valores comuns com aspas simples (como `"D'Avila"` ou `"Santa Bárbara d'Oeste"`) quebram a consulta ou alteram sua lógica. Usar `spark.sql(..., args={"regiao": var})` envia valores separados da gramática SQL e elimina esse risco.
