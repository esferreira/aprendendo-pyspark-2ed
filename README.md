# Repositório Oficial — *Aprendendo PySpark (2ª Edição)*

Código executável, dados sintéticos, roteiros de dados abertos, exercícios e testes automatizados do livro **Aprendendo PySpark — 2ª Edição** (versão-alvo: **Apache Spark 4.3.0**).

> **Regra desta edição:** todo código apresentado no livro existe neste repositório e é validado em execução real.

---

## 1. Pré-requisitos

- **Python** `3.11` ou superior (testado em `3.11`–`3.14`)
- **Java 21 (LTS)** com `JAVA_HOME` configurado no sistema
- **`uv`** (recomendado) ou **Docker**

### Nota sobre versões e Delta Lake
Este repositório fixa **`pyspark[connect]==4.3.0`**, última versão estável da série Spark 4.x na data de abertura da edição (`30/10/2026`).  
Em `10/12/2026`, o pacote `delta-spark==4.4.1` declara compatibilidade até `pyspark<=4.2.0`; por isso, os recursos de Delta Lake serão isolados em seu próprio extra/ambiente quando chegarmos ao Capítulo 12.

---

## 2. Como configurar e testar o seu ambiente

Dentro da pasta `repositorio/`:

```bash
uv sync
uv run python -m aprendendo_pyspark.verificar_ambiente
uv run python dados/gerar_dados.py
```

Para validar suas respostas nos exercícios:

```bash
# Testa os exemplos e AS SUAS respostas em exercicios/
uv run pytest -v

# Valida o repositorio contra o gabarito oficial em solucoes/ (usado no CI)
uv run pytest --gabarito -v
```

### Dados abertos reais

Para baixar os conjuntos públicos oficiais da CVM usados nos experimentos de múltiplas partições (veja detalhes e licenças em `dados/CATALOGO.md`):

```bash
uv run python dados/baixar_dados.py
```

### Alternativa via Docker (ambiente Linux idêntico ao CI)

```bash
docker build -t aprendendo-pyspark-2ed .
docker run --rm aprendendo-pyspark-2ed
```

---

## 3. Mapa Capítulo → Pasta

| Capítulo | Pasta no repositório | Estado |
| :--- | :--- | :--- |
| Cap. 2 — Montando o laboratório | `capitulos/cap02_montando_o_laboratorio/` | Completo |
| Cap. 3 — Como o Spark pensa | `capitulos/cap03_como_o_spark_pensa/` | Completo (piloto revisado) |
| Demais capítulos e projeto final | Lotes 1 a 4 | Planejados conforme `SUMARIO.md` |
