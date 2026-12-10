"""Exemplo 03 do Capitulo 1 (Quebre de proposito): abrir SparkSession em laco vs sessao unica."""

from pathlib import Path
import shutil
import tempfile
import time

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_PEQUENO = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def medir_sessao_em_laco(num_arquivos: int = 5) -> dict[str, object]:
    pasta = Path(tempfile.mkdtemp(prefix="cap01_laco_"))
    try:
        linhas = CAMINHO_PEQUENO.read_text(encoding="utf-8").splitlines()
        cabecalho, corpo = linhas[0], linhas[1:1001]
        fatia = len(corpo) // num_arquivos
        arquivos: list[str] = []
        for i in range(num_arquivos):
            arq = pasta / f"lote_{i}.csv"
            bloco = [cabecalho] + corpo[i * fatia : (i + 1) * fatia]
            arq.write_text("\n".join(bloco) + "\n", encoding="utf-8")
            arquivos.append(str(arq))

        # 1. Antipadrao: abrir e fechar uma SparkSession dentro do laco.
        t0 = time.perf_counter()
        total_laco = 0
        for i, arq in enumerate(arquivos):
            s = criar_sessao(f"cap01_laco_{i}", master="local[*]")
            try:
                total_laco += (
                    s.read.option("header", True)
                    .csv(arq)
                    .filter(F.col("status") == "entregue")
                    .count()
                )
            finally:
                s.stop()
        tempo_laco = round(time.perf_counter() - t0, 4)

        # 2. Forma correta: 1 sessao unica lendo todos os arquivos de uma vez.
        t1 = time.perf_counter()
        s_unica = criar_sessao("cap01_sessao_unica", master="local[*]")
        try:
            total_unico = (
                s_unica.read.option("header", True)
                .csv(arquivos)
                .filter(F.col("status") == "entregue")
                .count()
            )
        finally:
            s_unica.stop()
        tempo_unico = round(time.perf_counter() - t1, 4)

        return {
            "num_arquivos": num_arquivos,
            "total_laco": total_laco,
            "total_unico": total_unico,
            "tempo_laco_s": tempo_laco,
            "tempo_unico_s": tempo_unico,
            "fator": round(tempo_laco / max(tempo_unico, 0.0001), 2),
        }
    finally:
        shutil.rmtree(pasta, ignore_errors=True)


if __name__ == "__main__":
    res = medir_sessao_em_laco(num_arquivos=5)
    fator_proj = res["tempo_laco_s"] * 10
    print(f"Arquivos processados: {res['num_arquivos']} | entregues iguais: {res['total_laco'] == res['total_unico']} ({res['total_unico']})")
    print(f"Antipadrão (5 SparkSessions em laço): {res['tempo_laco_s']:.4f} s")
    print(f"Sessão única lendo lista de arquivos: {res['tempo_unico_s']:.4f} s (~{res['fator']}x mais rápida)")
    print(f"Projeção linear para 50 arquivos no antipadrão: ~{fator_proj:.1f} s só em subida/descida de sessão")
