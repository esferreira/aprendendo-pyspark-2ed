# Discussão — Seção 🧠 "Pare e pense" (Capítulo 2)

---

### 1. Se `uv` criou um `.venv` com Python e PySpark, por que ainda precisamos de Java 21 instalado na máquina para rodar o Spark clássico local?

Porque o núcleo de execução distribuída do Apache Spark (leitura paralela, otimizador Catalyst, gerenciamento de memória e tarefas) roda dentro da **JVM (Java Virtual Machine)**. O pacote `pyspark` instalado pelo `uv` já traz os arquivos `.jar` do Spark, mas o computador precisa de um executável `java` (Java 21) para abrir essa máquina virtual. No modo **Spark Connect**, o seu computador local funciona apenas como cliente Python leve se conectando a um servidor remoto que já tem sua própria JVM.

---

### 2. Por que fixar as versões no `pyproject.toml` e no `uv.lock` em vez de rodar apenas `pip install pyspark`?

Sem travar versões, um código escrito hoje em `4.3.0` pode receber automaticamente uma atualização futura (`5.0.0`, mudanças no modo ANSI ou alterações em bibliotecas auxiliares como `pyarrow`) e quebrar meses depois na máquina de um colega ou no ambiente de produção. Com `pyproject.toml` + `uv.lock`, você garante que todos no time reproduzam exatamente as mesmas versões.

---

### 3. Por que o comando `df.write.parquet(...)` costuma falhar no Windows puro mesmo quando `spark.read.csv(...)` e `.show()` funcionam perfeitamente?

Para gravar arquivos em disco e ajustar permissões de diretório no estilo POSIX, as bibliotecas do Hadoop embutidas no Spark tentam chamar o binário auxiliar `winutils.exe` apontado por `HADOOP_HOME`. Na leitura de arquivos pequenos e computações em memória, esse binário não chega a travar o processo (emite apenas um aviso `WARN Shell`). Na escrita com `df.write`, o `RawLocalFileSystem` do Hadoop exige `winutils.exe` para definir permissões e lança exceção se `HADOOP_HOME` estiver ausente — problema que desaparece dentro do contêiner Docker ou no WSL2 (Linux).
