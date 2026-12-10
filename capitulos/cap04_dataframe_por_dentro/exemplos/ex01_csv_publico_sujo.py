"""Exemplo 01 do Capitulo 4: lendo CSV publico real da CVM (separador e encoding)."""

from pathlib import Path

from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_CAD_FI = (
    Path(__file__).resolve().parents[3]
    / "dados"
    / "abertos"
    / "cvm_fundos"
    / "cad_fi.csv"
)


def comparar_leitura_cad_fi(spark: SparkSession) -> dict[str, object] | None:
    if not CAMINHO_CAD_FI.exists():
        return None

    # 1. Leitura ingênua sem sep e sem encoding (tudo vira 1 coluna com ';' e acentos quebrados).
    df_errado = spark.read.option("header", True).csv(str(CAMINHO_CAD_FI))
    colunas_erradas = len(df_errado.columns)

    # 1b. Leitura com sep=';' mas SEM informar encoding ISO-8859-1 -> mojibake real nos acentos.
    df_sem_enc = (
        spark.read.option("header", True)
        .option("sep", ";")
        .csv(str(CAMINHO_CAD_FI))
    )
    linha_mojibake = (
        df_sem_enc.filter("CNPJ_FUNDO = '00.000.756/0001-30'")
        .select("CNPJ_FUNDO", "DENOM_SOCIAL")
        .limit(1)
        .collect()
    )

    # 2. Leitura correta informando separador ';' e codificação ISO-8859-1.
    df_certo = (
        spark.read.option("header", True)
        .option("sep", ";")
        .option("encoding", "ISO-8859-1")
        .csv(str(CAMINHO_CAD_FI))
    )
    linha_correta_acento = (
        df_certo.filter("CNPJ_FUNDO = '00.000.756/0001-30'")
        .select("CNPJ_FUNDO", "DENOM_SOCIAL")
        .limit(1)
        .collect()
    )
    amostra = (
        df_certo.select("CNPJ_FUNDO", "DENOM_SOCIAL", "CLASSE", "SIT")
        .filter("CLASSE IS NOT NULL")
        .limit(4)
        .collect()
    )

    return {
        "colunas_leitura_ingenua": colunas_erradas,
        "colunas_leitura_correta": len(df_certo.columns),
        "total_registros": df_certo.count(),
        "mojibake": linha_mojibake[0]["DENOM_SOCIAL"][:42] if linha_mojibake else "",
        "sem_mojibake": linha_correta_acento[0]["DENOM_SOCIAL"][:42] if linha_correta_acento else "",
        "amostra": [
            (r["CNPJ_FUNDO"], r["DENOM_SOCIAL"][:36], r["CLASSE"], r["SIT"])
            for r in amostra
        ],
    }


if __name__ == "__main__":
    spark = criar_sessao("cap04_ex01_csv_sujo")
    res = comparar_leitura_cad_fi(spark)
    if res is None:
        print("Arquivo cad_fi.csv não encontrado. Rode: uv run python dados/baixar_dados.py")
    else:
        print(f"Colunas na leitura padrão (errada): {res['colunas_leitura_ingenua']}")
        print(f"Colunas com sep=';' e ISO-8859-1:   {res['colunas_leitura_correta']}")
        print(f"Registros no cadastro CVM (cad_fi): {res['total_registros']:,}".replace(",", "."))
        print(f"Sem encoding='ISO-8859-1' (mojibake): {res['mojibake']}")
        print(f"Com encoding='ISO-8859-1' (correto):  {res['sem_mojibake']}")
        print("\nAmostra:")
        for cnpj, nome, classe, sit in res["amostra"]:
            print(f"  {cnpj} | {nome:<36} | {classe:<18} | {sit}")
    spark.stop()
