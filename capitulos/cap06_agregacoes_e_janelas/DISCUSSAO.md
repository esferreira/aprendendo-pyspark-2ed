# Discussão — Seção 🧠 "Pare e pense" (Capítulo 6)

### 1. Qual é a diferença fundamental entre resumir com `groupBy().agg()` e calcular uma métrica usando `Window.partitionBy(...)`?
`groupBy().agg()` **colapsa** todas as linhas do grupo em uma única linha de saída (perde o detalhe individual). Já `Window.partitionBy(...)` **preserva todas as linhas originais**, acrescentando o cálculo do grupo ou da vizinhança como uma nova coluna em cada registro.

### 2. Quando dois fundos ou vendedores empatam no critério de ordenação, qual muda entre `row_number()`, `rank()` e `dense_rank()`?
- `row_number()` sempre atribui números únicos sequenciais (`1, 2, 3`), quebrando empates de forma arbitrária se não houver coluna de desempate;
- `rank()` repete a posição em empates e **pula** a próxima (`1, 1, 3`);
- `dense_rank()` repete a posição sem pular números (`1, 1, 2`).

### 3. Por que omitir `partitionBy(...)` dentro de um `Window.orderBy(...)` costuma derrubar um job grande?
Sem `partitionBy`, o Spark precisa ordenar o conjunto inteiro em uma única partição (`Exchange SinglePartition`), concentrando 100% dos dados em um único executor e arriscando estouro de memória e perda total de paralelismo.
