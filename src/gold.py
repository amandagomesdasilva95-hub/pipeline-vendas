"""Gold: recalcula só os dias e os meses afetados pela carga."""
from comum import RAIZ, Lakehouse, lista_sql


def _sql(nome: str) -> str:
    return (RAIZ / f"sql/{nome}.sql").read_text(encoding="utf-8")


def processar(lake: Lakehouse, dias: list):
    if not dias:
        return
    meses = {d.replace(day=1) for d in dias}
    for nome in ("lojas", "metas", "produtos"):
        lake.referencia(nome).createOrReplaceTempView(f"tb_referencia_{nome}")

    onde = f"dt_venda in ({lista_sql(dias)})"
    lake.ler("tb_silver_vendas").where(onde).createOrReplaceTempView("tb_silver_vendas")
    lake.substituir(lake.spark.sql(_sql("tb_gold_vendas_diarias")), "tb_gold_vendas_diarias", onde)

    diarias = lake.ler("tb_gold_vendas_diarias")
    diarias.createOrReplaceTempView("tb_gold_vendas_diarias")
    lake.substituir(lake.spark.sql(_sql("tb_gold_desempenhos_mensais")).where(f"dt_mes in ({lista_sql(meses)})"),
                    "tb_gold_desempenhos_mensais", f"dt_mes in ({lista_sql(meses)})")
