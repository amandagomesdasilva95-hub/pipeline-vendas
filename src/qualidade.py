"""Testes nas tabelas prontas. Cada consulta devolve a quantidade de problemas: o esperado é zero."""
from comum import Lakehouse

TABELAS = ["tb_bronze_vendas", "tb_silver_vendas", "tb_silver_vendas_rejeitadas", "tb_gold_vendas_diarias", "tb_gold_desempenhos_mensais"]
TESTES = {
    "venda repetida na silver": "select count(*) - count(distinct id_venda_pk) from tb_silver_vendas",
    "venda perdida entre bronze e silver": """
        select count(distinct b.numero_venda) from tb_bronze_vendas b
        left anti join tb_silver_vendas s on s.id_venda_pk = b.numero_venda
        left anti join tb_silver_vendas_rejeitadas r on r.id_venda_pk = b.numero_venda""",
    "dia sem arquivo": """
        select datediff(max(dt), min(dt)) + 1 - count(distinct dt)
        from (select to_date(substring(ds_arquivo_origem, 8, 10)) as dt from tb_bronze_vendas)""",
    "linha repetida na gold diária": """
        select count(*) from (select 1 from tb_gold_vendas_diarias group by dt_venda, id_loja_fk, nm_categoria having count(*) > 1)""",
    "receita da gold diária difere da silver": """
        select count(*) from (select dt_venda, sum(vl_total_brl) as v from tb_silver_vendas where not st_cancelada group by 1) s
        full join (select dt_venda, sum(vl_receita_brl) as v from tb_gold_vendas_diarias group by 1) g using (dt_venda)
        where coalesce(s.v, 0) <> coalesce(g.v, 0)""",
    "receita mensal difere da diária": """
        select count(*) from (select trunc(dt_venda, 'MM') as m, sum(vl_receita_brl) as v from tb_gold_vendas_diarias group by 1) d
        full join (select dt_mes as m, sum(vl_receita_brl) as v from tb_gold_desempenhos_mensais group by 1) g using (m)
        where coalesce(d.v, 0) <> coalesce(g.v, 0)""",
}


class QualidadeReprovada(Exception):
    """Pelo menos um teste encontrou problema."""


def testar(lake: Lakehouse) -> dict:
    for t in TABELAS:
        lake.ler(t).createOrReplaceTempView(t)
    resultado = {nome: lake.spark.sql(sql).first()[0] for nome, sql in TESTES.items()}
    if any(resultado.values()):
        raise QualidadeReprovada("; ".join(f"{n}: {q}" for n, q in resultado.items() if q))
    return resultado
