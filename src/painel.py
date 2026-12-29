"""Monta o painel: copia as páginas e grava os dados que elas leem."""
import json
import shutil
from pathlib import Path

from comum import RAIZ, Lakehouse

CONSULTAS = {
    "vendas": "select * from tb_gold_vendas_diarias order by dt_venda, id_loja_fk, nm_categoria",
    "metas": "select dt_mes, id_loja_fk, nm_loja, st_mes_fechado, vl_meta_brl from tb_gold_desempenhos_mensais order by 1, 2",
    "recebidas": """
        select to_date(substring(ds_arquivo_origem, 8, 10)) as dt_arquivo, try_cast(loja as int) as id_loja_fk, count(*) as qt_linha
        from tb_bronze_vendas group by all order by 1, 2""",
    "rejeitadas": """
        select to_date(substring(ds_arquivo_origem, 8, 10)) as dt_arquivo, id_loja_fk, ds_motivo_rejeicao, count(*) as qt_linha
        from tb_silver_vendas_rejeitadas group by all order by 1, 2, 3""",
}


def publicar(lake: Lakehouse, destino: Path):
    for t in ("tb_bronze_vendas", "tb_silver_vendas_rejeitadas", "tb_gold_vendas_diarias", "tb_gold_desempenhos_mensais"):
        lake.ler(t).createOrReplaceTempView(t)
    dados = {}
    for nome, sql in CONSULTAS.items():
        df = lake.spark.sql(sql)
        texto = {c for c, tipo in df.dtypes if tipo == "date"}
        valor = {c for c, tipo in df.dtypes if tipo.startswith("decimal")}
        dados[nome] = {"colunas": df.columns, "linhas": [
            [str(l[c]) if c in texto else float(l[c]) if c in valor else l[c] for c in df.columns] for l in df.collect()]}
    shutil.copytree(RAIZ / "painel", destino, dirs_exist_ok=True)
    (destino / "dados.json").write_text(json.dumps(dados, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
