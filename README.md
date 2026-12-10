# Repositório Oficial — *Aprendendo PySpark (2ª Edição)*

Código executável, dados sintéticos, exercícios e testes automatizados do livro **Aprendendo PySpark — 2ª Edição** (versão-alvo: **Apache Spark 4.3.0**).

> **Regra desta edição:** todo código apresentado no livro existe neste repositório e é validado com testes reais antes de ir para a página.

---

## 1. Pré-requisitos

- **Python** `3.11` ou superior (testado em `3.11`–`3.14`)
- **Java 21 (LTS)** com `JAVA_HOME` configurado no sistema
- **`uv`** (recomendado) ou **Docker**

### Nota sobre versões e Delta Lake
Este repositório fixa **`pyspark==4.3.0`**, última versão estável da série Spark 4.x na data de abertura da edição (`30/10/2026`).  
No momento da configuração inicial deste ambiente (`10/12/2026`), o pacote `delta-spark==4.4.1` declara compatibilidade apenas até `pyspark<=4.2.0`; por isso, os recursos de Delta Lake serão isolados em seu próprio extra ou versão dedicada quando chegarmos ao Capítulo 12.

---

## 2. Como configurar e rodar tudo com um comando

Dentro da pasta `repositorio/`:

```bash
uv sync
uv run python dados/gerar_dados.py
uv run pytest -v
```

### Alternativa via Docker (ambiente Linux idêntico ao CI)

```bash
docker build -t aprendendo-pyspark-2ed .
docker run --rm aprendendo-pyspark-2ed
```

---

## 3. Dados utilizados

Os exemplos da Parte I usam `dados/pedidos_varejo.csv` (15.000 linhas geradas de forma determinística com semente `42` pelo script `dados/gerar_dados.py`, sem dados pessoais reais).

---

## 4. Mapa Capítulo → Pasta

| Capítulo | Pasta no repositório | Estado |
| :--- | :--- | :--- |
| Cap. 3 — Como o Spark pensa | `capitulos/cap03_como_o_spark_pensa/` | Completo (piloto) |
| Demais capítulos e projeto final | Lotes 1 a 4 | Planejados conforme `SUMARIO.md` |
