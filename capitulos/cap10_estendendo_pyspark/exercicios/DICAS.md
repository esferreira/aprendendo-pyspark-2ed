# Dicas — Capítulo 10

## 🟢 Aquecimento (`converter_udf_em_nativa`)
- `F.regexp_replace(F.col("cnpj"), r"\D", "")` remove pontos, barras e traços dentro da JVM sem abrir processo Python.
- `F.when(F.col("vl_patrimonio") >= 10_000_000.0, F.lit("ALTO")).otherwise(F.lit("PADRAO"))` substitui qualquer `if/else` de UDF escalar.

## 🟡 Aplicação (`criar_arrow_udf_score`)
- Use `import pyarrow.compute as pc`:
  - `cond = pc.greater(valor_a, valor_b)`
  - `calculado = pc.round(pc.multiply(pc.subtract(valor_a, valor_b), 0.15), 2)`
  - `return pc.if_else(cond, calculado, 0.0)`

## 🔴 Desafio (`registrar_e_executar_extensoes`)
- Na UDTF: `if texto is None: return` e itere sobre `texto.split(",")` fazendo `yield (parte.strip(),)` quando `parte.strip()` não for vazio.
- No Data Source: defina `@classmethod def name(cls) -> str: return "catalogo_jsonl"`, `def schema(self) -> str: return "id INT, categoria STRING"` e no `DataSourceReader.read(self, partition)` leia cada linha não vazia com `json.loads` e faça `yield (int(obj["id"]), str(obj["categoria"]))`.
