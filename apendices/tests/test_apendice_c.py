"""Valida os tres erros reproduzidos pelo script do Apendice C."""

from __future__ import annotations

from apendices.apendice_c_erros import demonstrar_erros_apendice_c


def test_apendice_c_reproduz_erros_esperados(spark) -> None:
    res = demonstrar_erros_apendice_c(spark)
    assert "UNRESOLVED_COLUMN.WITH_SUGGESTION" in res["unresolved_column"]
    assert "PicklingError" in res["udf_pickling"]
    assert "_thread.lock" in res["udf_pickling"]
    assert "spark.driver.maxResultSize" in res["driver_max_result_size"]
