# Dicas — Capítulo 13: Lendo o plano de execução

## 🟢 Aquecimento (`inspecionar_otimizacoes_catalyst`)
- Você pode importar `from capitulos.cap13_lendo_o_plano.exemplos._comum_cap13 import capturar_plano`.
- Em `mode="extended"`, o Spark imprime as cabeças `== Parsed Logical Plan ==`, `== Analyzed Logical Plan ==`, `== Optimized Logical Plan ==` e `== Physical Plan ==`.
- Ao multiplicar `F.lit(1000) * F.lit(1000)`, o Catalyst calcula `1000000` (ou `1000000.0` / `1.0E6`) já no *Optimized Logical Plan*.

## 🟡 Aplicação (`comparar_planos_filtro_limpo_vs_funcao`)
- Capture o plano em modo `"formatted"` antes de devolver o dicionário.
- Os dois DataFrames precisam devolver exatamente os mesmos registros; o que muda é a expressão dentro de `Filter` no plano físico.

## 🔴 Desafio (`medir_coalescencia_aqe`)
- `agg.rdd.getNumPartitions()` força a leitura das partições resultantes **depois** da ação `.collect()` (ou você pode olhar após materializar o estágio adaptativo).
- Sempre restaure `spark.conf.set(...)` dentro do bloco `finally:` para não afetar outros testes da suíte.
