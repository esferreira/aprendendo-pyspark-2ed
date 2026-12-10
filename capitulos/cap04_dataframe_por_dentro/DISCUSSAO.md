# Discussão — Seção 🧠 "Pare e pense" (Capítulo 4)

### 1. Por que `inferSchema=True` costuma ser aceito na exploração rápida, mas perigoso em um pipeline agendado?
Primeiro, porque `inferSchema=True` lê o arquivo para adivinhar tipos (pagando uma passagem extra em CSVs grandes); segundo, porque os tipos mudam conforme o conteúdo daquele dia (por exemplo, se hoje todas as notas vieram preenchidas e amanhã aparece `"N/A"`, a coluna vira `STRING` silenciosamente e quebra etapas seguintes); terceiro, porque códigos como CEP e CNPJ com zero à esquerda viram inteiros e perdem o zero.

### 2. Se um `DataFrame` é imutável, encadear 10 transformações cria 10 cópias inteiras dos dados na memória?
Não. Um `DataFrame` não guarda uma cópia materializada das linhas após cada método: ele guarda a descrição lógica (DAG) apontando para a origem. A imutabilidade acontece no plano lógico e garante que nenhuma transformação altere acidentalmente outra variável que apontava para o estado anterior.
