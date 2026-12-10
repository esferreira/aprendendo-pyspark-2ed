# Discussão — Seção 🧠 "Pare e pense" (Capítulo 5)

### 1. Se `spark.sql.ansi.enabled = true` quebra o pipeline quando aparece um `"N/A"`, por que o Spark 4 mudou o padrão para ANSI ligado em vez de continuar devolvendo `NULL` silencioso?
Porque um `NULL` silencioso no meio de uma soma financeira ou taxa de conversão distorce relatórios gerenciais sem avisar ninguém. Falhar ruidosamente (fail fast) no momento em que o dado viola o contrato obriga o time a investigar a causa raiz ou decidir conscientemente usar `try_cast`/`try_divide` em colunas específicas.

### 2. Qual a diferença prática entre usar `F.when(F.col("qtd") != 0, F.col("total") / F.col("qtd"))` e `F.try_divide("total", "qtd")` sob modo ANSI?
Ambos evitam o erro `DIVIDE_BY_ZERO`, mas `try_divide` já encapsula a proteção direto no operador SQL sem depender da ordem de avaliação dentro de expressões mais complexas, além de deixar explícita no plano físico a intenção de tolerar erro aritmético naquela coluna específica.
