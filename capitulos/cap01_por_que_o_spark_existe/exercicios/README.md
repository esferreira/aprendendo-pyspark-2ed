# Exercícios — Capítulo 1: Por que o Spark existe

Resolva em `exercicios_cap01.py` e valide com:

```bash
uv run pytest capitulos/cap01_por_que_o_spark_existe/tests -v
```

Consulte [`DICAS.md`](DICAS.md) se travar antes de olhar `solucoes/solucoes_cap01.py`.

---

## 🟢 Aquecimento — Escolha arquitetural fundamentada
Implemente `recomendar_ferramenta(tamanho_gb, precisa_cluster, ecossistema_lakehouse)`:
- Receba o volume estimado em GB (`float`), se há exigência de rodar distribuído em múltiplos nós (`bool`) e se o pipeline já grava tabelas governadas em lakehouse/Delta (`bool`).
- Retorne uma string entre `"duckdb_ou_polars"`, `"pandas"` ou `"pyspark"` de acordo com os critérios do capítulo (bases pequenas em nó único sem exigência distribuída ficam em ferramentas locais; volumes grandes ou necessidade distribuída/lakehouse vão para `"pyspark"`).

## 🟡 Aplicação — Equivalência de resultados entre motores
Implemente `resumir_entregues_pyspark(df_pedidos)`:
- Receba o `DataFrame` de pedidos e devolva um `DataFrame` agregado por `regiao` contendo apenas pedidos com `status == "entregue"`, com as colunas `regiao` e `qtd_entregues` (ordenada por `regiao`).

## 🔴 Desafio — Auditoria de custo de coordenação
Um time tem 50 arquivos CSV mensais pequenos (~2 MB cada = 100 MB no total) e criou um loop em Python que abre **uma nova `SparkSession` dentro do loop para cada arquivo**.
**Seu desafio (problema aberto):** implemente `diagnosticar_antipadrao_sessao(num_arquivos, tempo_subida_s)` calculando o desperdício de inicialização em segundos (mantendo uma sessão única ou lendo em nó único vs. abrir `N` sessões) e devolvendo um dicionário com `"desperdicio_s"` (`float` positivo igual ao tempo gasto subindo sessões desnecessárias) e `"recomendacao"` (`"sessao_unica_ou_motor_local"`).
