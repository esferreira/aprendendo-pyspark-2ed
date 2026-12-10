# Exercícios — Capítulo 3: Como o Spark pensa

Resolva as funções em `exercicios_cap03.py` (sem modificar as assinaturas) e valide **as suas respostas** dentro da pasta `repositorio/` com:

```bash
uv run pytest capitulos/cap03_como_o_spark_pensa/tests -v
```

*(Por padrão, o `pytest` testa o código que você escreveu em `exercicios_cap03.py`. O comando com `--gabarito` é usado pelo CI ou se você quiser rodar os testes sobre `solucoes/solucoes_cap03.py`.)*

Tente responder **sem IA** primeiro. Se travar em algum exercício, abra [`DICAS.md`](DICAS.md) nesta mesma pasta antes de consultar `solucoes/solucoes_cap03.py`.

---

## 🟢 Aquecimento — Transformação estreita e avaliação preguiçosa

Implemente `filtrar_pedidos_entregues_com_total(df_pedidos)`:
- Filtre apenas registros com `status == "entregue"`.
- Crie a coluna `valor_total` igual a `round(quantidade * preco_unitario, 2)`.
- Retorne um novo `DataFrame` contendo apenas as colunas `id_pedido`, `regiao`, `categoria`, `valor_total`.
- **Requisito arquitetural:** o plano físico resultante **não** deve conter nenhum operador de embaralhamento (`Exchange`).

---

## 🟡 Aplicação — Fronteira de estágio (*shuffle*) e retorno preguiçoso

Implemente `resumo_faturamento_por_regiao(df_pedidos)`:
- Reaproveite a filtragem de pedidos entregues e o cálculo de `valor_total`.
- Agregue por `regiao` calculando:
  - `qtd_pedidos` (`count("*")`)
  - `faturamento_total` (`round(sum("valor_total"), 2)`)
- Ordene de forma decrescente por `faturamento_total`.
- Retorne o `DataFrame` agregado (sem chamar `collect()` dentro da função — quem decide a ação é o chamador).

---

## 🔴 Desafio — Auditoria aberta de um código problemático

Uma colega recebeu de uma IA a função abaixo para medir quantos pedidos entregues da região `"Sul"` existem e por quantas partições eles ficaram distribuídos:

```python
from pyspark.sql import DataFrame, functions as F


def contagem_nao_otimizada(df_pedidos: DataFrame) -> tuple[int, int]:
    """Código herdado com gargalos conceituais para você substituir."""
    df_espalhado = df_pedidos.repartition(100)
    _ = df_espalhado.count()

    df_sul = df_espalhado.filter(F.col("regiao") == "Sul")
    linhas = df_sul.collect()

    contagem = len(linhas)
    particoes_ocupadas = len(
        {r["pid"] for r in df_sul.withColumn("pid", F.spark_partition_id()).select("pid").collect()}
    )
    return contagem, particoes_ocupadas
```

Repare nos problemas escondidos: um `repartition(100)` antes do filtro gera *shuffle* precoce e dezenas de tarefas desnecessárias; um `.count()` perdido dispara trabalho repetido; e `.collect()` puxa todas as linhas da região `"Sul"` para a memória do *driver* só para chamar `len(...)`.

**Seu desafio (problema aberto):** implemente `auditar_particoes_sul(df_pedidos)` eliminando o *shuffle* desnecessário e trazendo para o *driver* apenas métricas agregadas (nunca as linhas brutas).

**Contrato mínimo exigido pelos testes:**
- Retorne um dicionário Python com as chaves:
  - `"contagem_sul"` (`int`): total exato de pedidos onde `regiao == "Sul"`;
  - `"particoes_com_dados"` (`int`): quantidade de partições distintas com pelo menos uma linha após o filtro;
  - `"houve_shuffle_no_filtro"` (`bool`): deve ser `False` (comprovando ausência de `Exchange` no plano físico do filtro).
- Não use `.rdd` nem `_jdf` (seu código deve continuar compatível com Spark Connect; use `aprendendo_pyspark.diagnostico.plano_fisico` se quiser inspecionar o plano).
