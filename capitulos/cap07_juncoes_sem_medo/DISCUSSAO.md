# Discussão — Seção 🧠 "Pare e pense" (Capítulo 7)

### 1. Por que conferir apenas a contagem de linhas antes e depois de um `LEFT JOIN` evita erros financeiros silenciosos?
Em um relacionamento esperado **N:1** (muitas vendas/cotas para 1 cliente/fundo), o `LEFT JOIN` nunca deve gerar **mais** linhas do que a tabela da esquerda. Se a contagem aumentar (como de `486.602` para `489.424` ao cruzar `inf_diario_fi_202611` com `cad_fi`), a tabela da direita tem chaves repetidas multiplicando valores numéricos da esquerda.

### 2. Quando `left_semi` substitui um `INNER JOIN` seguido de `.distinct()`?
Sempre que você só precisa verificar se a chave existe na outra tabela sem trazer nenhuma coluna dela. O `left_semi` devolve no máximo uma cópia de cada linha da esquerda e evita o custo de multiplicação seguido de deduplicação global (`distinct()`).
