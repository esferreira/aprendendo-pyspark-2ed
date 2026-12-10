# Discussão — Capítulo 9: Dados bagunçados e semiestruturados

## Resumo dos aprendizados executados
1. **JSON identado exige `multiLine=True`:** ler `municipios.json` do IBGE sem essa opção quebra em `_corrupt_record`; com `multiLine=True`, os 5.571 municípios são lidos como `STRUCT` de 4 níveis.
2. **Chaves com hífen exigem crases:** nomes reais de APIs governamentais como `regiao-imediata` e `regiao-intermediaria` precisam de `` `...` `` em `F.col(...)`.
3. **`explode` descarta arrays vazios e `NULL`:** prefira `explode_outer` para manter pedidos sem itens, ou **Higher-Order Functions (`transform`, `filter`, `aggregate`)** quando você precisa apenas calcular valores no mesmo grão do registro sem multiplicar linhas.
4. **`TIMESTAMP` vs `TIMESTAMP_NTZ`:** `TIMESTAMP` representa um instante absoluto exibido conforme `spark.sql.session.timeZone` (virando o dia no Brasil para eventos após 21h `-03:00` / 00h `UTC`); `TIMESTAMP_NTZ` guarda data/hora literal de relógio local sem fuso.
5. **`VARIANT` no Spark 4.3:** `try_parse_json` + `try_variant_get` toleram evolução de esquema e isolam JSONs corrompidos como `NULL`, enquanto `regexp_extract` no texto cru erra silenciosamente diante de objetos aninhados com chaves repetidas.
