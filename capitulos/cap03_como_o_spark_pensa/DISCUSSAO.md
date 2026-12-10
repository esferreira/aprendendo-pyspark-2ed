# Discussão — Seção 🧠 "Pare e pense" (Capítulo 3)

Estas reflexões complementam as perguntas deixadas em aberto no texto do Capítulo 3. Use-as para comparar o seu raciocínio depois de formular uma resposta própria.

---

### 1. Se `df.filter(...)` não executa o filtro na hora, por que um erro de nome de coluna costuma aparecer imediatamente no terminal antes mesmo do `show()` ou `count()`?

Porque **executar dados** e **validar o contrato lógico da consulta** são fases diferentes.
- No **Spark clássico** (com `SparkContext` local), quando você chama `df.select("coluna_que_nao_existe")`, o *driver* imediatamente pede ao otimizador **Catalyst** para **analisar** (*analyze*) o novo nó do plano lógico contra o *schema* já conhecido da tabela de origem. Se a coluna não existe, o erro `UNRESOLVED_COLUMN` explode antes de agendar qualquer *job* nos executores.
- **Nuance importante no Spark Connect:** na arquitetura cliente/servidor (*Spark Connect*), o cliente apenas empacota planos lógicos não resolvidos em *protobuf* e muitos erros de análise só são descobertos quando o servidor recebe o plano (por exemplo, na ação ou ao inspecionar metadados como `.columns` ou `.schema`). Entender essa separação evita confundir "erro de contrato lógico" com "processamento físico de dados".

---

### 2. Se `coalesce(2)` evita o *shuffle* completo enquanto `repartition(4)` força um *shuffle*, por que não usar `coalesce` em todos os casos?

Porque `coalesce` só **reduz** partições juntando partições vizinhas no mesmo nó, sem redistribuir os registros por igual.
- Se você tem 10 partições onde 1 partição gigante guarda 90% dos dados e reduz com `coalesce(2)`, essa partição gigante continuará concentrada em um único executor (assimetria / *skew*).
- Além disso, `coalesce` com número menor que o paralelismo do *stage* anterior pode restringir quantas tarefas rodam em paralelo **antes** mesmo do ponto em que você chamou `coalesce`, se não houver *shuffle* entre eles.
- Já `repartition` paga o preço do *shuffle* na rede justamente para **balancear** as linhas de forma uniforme entre as novas partições (ou agrupá-las por uma chave).

---

### 3. Em um teste técnico, alguém coloca `df.cache()` seguido de uma única ação `df.count()` no final do script. O `cache()` ajudou ou atrapalhou?

Atrapalhou! O `cache()` também é preguiçoso: na primeira ação (`count()`), o Spark calcula tudo e ainda paga o custo extra de serializar e armazenar os blocos em memória/disco para **reuso futuro**. Se não existe uma **segunda ação** lendo aquele mesmo `DataFrame` depois da primeira, o armazenamento em cache é trabalho jogado fora que consome RAM dos executores sem nunca ser lido novamente.
