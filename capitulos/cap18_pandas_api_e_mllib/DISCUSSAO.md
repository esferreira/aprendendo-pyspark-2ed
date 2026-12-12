# Discussao — Capitulo 18 (pandas API on Spark e MLlib)

## 1. O custo oculto do indice em `pyspark.pandas`
- No Spark `4.3.0`, `compute.default_index_type` vem configurado como `"distributed-sequence"` por padrao (`pyspark/pandas/config.py`).
- Cada tipo cria compromissos diferentes:
  - **`sequence`**: usa janela global sem `PARTITION BY` (`WindowExec`), forcando movimento para uma unica particao quando o indice sequencial rigoroso precisa ser materializado.
  - **`distributed-sequence`**: calcula a numeracao em duas passagens distribuidas (`count` por particao + deslocamento), mantendo paralelismo com custo extra.
  - **`distributed`**: gera IDs monotonicamente crescentes por particao sem ordem sequencial estrita — menor custo quando o codigo nunca depende de `0, 1, 2...`.
- Quando voce ja escreve em **DataFrame API pura** (`groupBy`, `agg`, `filter`), nao existe indice posicional algum para simular nem joins implicitos em operacoes entre tabelas.

## 2. `pyspark.ml` vs. `pyspark.mllib` e Spark Connect
- `pyspark.mllib` (baseado em RDD) esta em **modo de manutencao** desde o Spark 2.0 e falha no Spark Connect porque depende de `spark.sparkContext`.
- `pyspark.ml` (baseado em DataFrame) e a API principal e ganhou suporte distribuido via **Spark Connect** (`pyspark.ml.connect`), rodando modelos e pipelines sobre `SparkSession.builder.remote(...)` como provado em `ex03`.

## 3. Agregar no Spark vs. modelar na maquina certa
- Engenharia de atributos sobre milhoes ou bilhoes de eventos pertence ao Spark (`ex04`).
- Depois de reduzir a tabela de `100.000` eventos para `2.000` clientes (centenas de KB em memoria pandas), treinar em memoria local elimina latencia de agendamento de tarefas JVM a cada iteracao do otimizador, atingindo a mesma acuracia em uma fracao do tempo.
