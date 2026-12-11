"""Solucoes de referencia do Capitulo 11."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.diagnostico import plano_fisico


def salvar_e_ler_parquet_com_poda(
    spark: SparkSession,
    df: DataFrame,
    pasta_saida: Path | str,
    patrimonio_minimo: float,
) -> tuple[DataFrame, str]:
    """(Verde) Grava Parquet Snappy, rele selecionando 2 colunas + filtro e retorna plano."""
    destino = Path(pasta_saida)
    df.write.mode("overwrite").option("compression", "snappy").parquet(str(destino))

    df_filtrado = (
        spark.read.parquet(str(destino))
        .select("CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ")
        .filter(F.col("VL_PATRIM_LIQ") >= patrimonio_minimo)
        .orderBy("CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ")
    )
    return df_filtrado, plano_fisico(df_filtrado)


def gravar_particionado_controlado(
    df: DataFrame,
    pasta_saida: Path | str,
    coluna_particao: str,
    max_registros_por_arquivo: int,
) -> dict[str, int]:
    """(Amarelo) Grava particionado respeitando limite maxRecordsPerFile."""
    if coluna_particao not in df.columns:
        raise ValueError(f"Coluna de particao '{coluna_particao}' nao encontrada no esquema.")

    destino = Path(pasta_saida)
    (
        df.repartition(1, coluna_particao)
        .write.mode("overwrite")
        .option("maxRecordsPerFile", max_registros_por_arquivo)
        .partitionBy(coluna_particao)
        .parquet(str(destino))
    )

    pastas = [p for p in destino.iterdir() if p.is_dir() and not p.name.startswith(".")]
    arquivos = [p for p in destino.rglob("*.parquet") if p.is_file()]
    return {
        "pastas_particao": len(pastas),
        "arquivos_parquet": len(arquivos),
    }


def _medir_parquets(pasta: Path) -> tuple[int, float]:
    arqs = [p for p in pasta.rglob("*.parquet") if p.is_file()]
    if not arqs:
        return 0, 0.0
    total_bytes = sum(p.stat().st_size for p in arqs)
    return len(arqs), round(total_bytes / len(arqs) / 1024, 1)


def diagnosticar_e_compactar_small_files(
    spark: SparkSession,
    pasta_origem: Path | str,
    pasta_destino: Path | str,
    num_arquivos_alvo: int = 1,
) -> dict[str, int | float]:
    """(Vermelho) Mede small files na origem, compacta para destino e confere contagem."""
    origem = Path(pasta_origem)
    destino = Path(pasta_destino)
    if num_arquivos_alvo < 1:
        raise ValueError("num_arquivos_alvo deve ser >= 1.")

    arquivos_antes, kb_medio_antes = _medir_parquets(origem)
    df_origem = spark.read.parquet(str(origem))
    linhas_antes = df_origem.count()

    df_origem.coalesce(num_arquivos_alvo).write.mode("overwrite").parquet(str(destino))

    linhas_depois = spark.read.parquet(str(destino)).count()
    arquivos_depois, kb_medio_depois = _medir_parquets(destino)
    return {
        "arquivos_antes": arquivos_antes,
        "arquivos_depois": arquivos_depois,
        "linhas_antes": linhas_antes,
        "linhas_depois": linhas_depois,
        "kb_medio_antes": kb_medio_antes,
        "kb_medio_depois": kb_medio_depois,
    }
