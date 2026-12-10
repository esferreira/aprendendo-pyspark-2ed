# Exercícios — Capítulo 3: Como o Spark pensa

Resolva as funções em `exercicios_cap03.py` (sem modificar as assinaturas) e valide com:

```bash
uv run pytest capitulos/cap03_como_o_spark_pensa/tests -v
```

Tente responder **sem IA** primeiro. Se travar, releia a seção correspondente do capítulo antes de consultar `solucoes/solucoes_cap03.py`.

---

## 🟢 Aquecimento — Transformação estreita e avaliação preguiçosa

Implemente `filtrar_pedidos_entregues_com_total(df_pedidos)`:
- Filtre apenas registros com `status == "entregue"`.
- Crie a coluna `valor_total` igual a `round(quantidade * preco_unitario, 2)`.
- Retorne um novo `DataFrame` contendo apenas as colunas `id_pedido`, `regiao`, `categoria`, `valor_total`.
- **Requisito arquitetural:** o plano físico resultante **não** deve conter nenhum operador de embaralhamento (`Exchange`).

## 🟡 Aplicação — Fronteira de estágio (*shuffle*) e contagem segura

Implemente `resumo_faturamento_por_regiao(df_pedidos)`:
- Reaproveite a filtragem de pedidos entregues e o cálculo de `valor_total`.
- Agregue por `regiao` calculando:
  - `qtd_pedidos` (`count("*")`)
  - `faturamento_total` (`round(sum("valor_total"), 2)`)
- Ordene de forma decrescente por `faturamento_total`.
- Retorne o `DataFrame` agregado (sem chamar `collect()` dentro da função — quem decide a ação é o chamador).

## 🔴 Desafio — Diagnóstico de partições e auditoria de um código problemático

Uma colega recebeu de uma IA a função `contagem_nao_otimizada` abaixo para descobrir quantos pedidos existem por partição após filtrar a região `"Sul"`, mas o código faz um *shuffle* desnecessário com `repartition(100)` antes do filtro e traz todas as linhas ao driver via `collect()` para contar em Python:

Implemente `auditar_particoes_sul(df_pedidos)` que:
1. Filtre `regiao == "Sul"` **sem** disparar `repartition` nem `collect` da tabela inteira.
2. Retorne um dicionário Python contendo:
   - `"contagem_sul"`: inteiro com o total exato de pedidos da região Sul (calculado no cluster).
   - `"particoes_com_dados"`: inteiro com quantas partições distintas continham linhas após o filtro (usando `F.spark_partition_id()`).
   - `"houve_shuffle_no_filtro"`: booleano indicando se o plano físico do DataFrame filtrado (antes da contagem agregada) contém `Exchange` (`False` esperado).
