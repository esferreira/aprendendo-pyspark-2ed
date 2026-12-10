# Exercícios — Capítulo 6: Agregações e funções de janela

Resolva em `exercicios_cap06.py` e valide com:

```bash
uv run pytest capitulos/cap06_agregacoes_e_janelas/tests -v
```

---

## 🟢 Aquecimento — Agregação múltipla por região
Implemente `resumir_vendas_por_regiao(df_pedidos)`:
- Receba o `DataFrame` de pedidos (já contendo `status`, `regiao`, `quantidade`, `preco_unitario`).
- Considere apenas `status == "entregue"` e devolva `regiao`, `qtd_pedidos` e `faturamento` (`round(sum(quantidade * preco_unitario), 2)`), ordenado por `regiao`.

## 🟡 Aplicação — Último evento de cada cliente e diferença anterior
Implemente `ultimo_pedido_com_variacao(df_historico)`:
- Receba um `DataFrame` com `id_cliente`, `data_pedido` e `valor`.
- Retorne um `DataFrame` com **apenas o último pedido** (`data_pedido` mais recente) de cada `id_cliente`, contendo as colunas `id_cliente`, `data_pedido`, `valor`, `valor_anterior` (valor do pedido imediatamente anterior do mesmo cliente, via `F.lag`) e `diferenca_anterior` (`round(valor - valor_anterior, 2)`), ordenado por `id_cliente`.

## 🔴 Desafio — Média móvel por fundo sem contaminar fronteiras
Um relatório financeiro precisa acompanhar a tendência de 3 registros consecutivos de patrimônio (`media_movel_3`) sem misturar dados de fundos diferentes e lidando com ordenação dentro de cada fundo.
**Seu desafio (problema aberto):** implemente `calcular_media_movel_3(df_cotas)` recebendo `cnpj`, `data` e `patrimonio`, retornando um `DataFrame` com a coluna adicional `media_movel_3` (`round` em 2 casas decimais) calculada sobre a janela física atual mais os **2 registros anteriores** do mesmo `cnpj` ordenados por `data`.
