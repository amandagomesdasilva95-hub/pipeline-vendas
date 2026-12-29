"""Executa o pipeline: bronze, silver, gold e testes. Rodar de novo não duplica nada."""
import argparse
import csv
from datetime import datetime, timezone
from pathlib import Path

import bronze
import gold
import painel
import qualidade
import silver
from comum import RAIZ, Lakehouse, criar_sessao

ARQUIVOS, EXECUCOES = "tb_controle_arquivos", "tb_controle_execucoes"
ESQUEMA_EXECUCAO = ("st_sucesso boolean, qt_arquivo int, qt_linha int, qt_linha_rejeitada int, qt_dia_recalculado int, qt_segundo int, "
                    "ts_inicio_utc timestamp, ds_erro string")


def pendentes(lake: Lakehouse) -> list[str]:
    """Arquivos da bronze que ainda não chegaram até a gold, inclusive os de uma execução que falhou no meio."""
    todos = lake.ler(bronze.TABELA).select("ds_arquivo_origem").distinct()
    if lake.existe(ARQUIVOS):
        todos = todos.join(lake.ler(ARQUIVOS), "ds_arquivo_origem", "left_anti")
    return sorted(l.ds_arquivo_origem for l in todos.collect())


def executar(lake: Lakehouse, origem) -> dict:
    inicio = datetime.now(timezone.utc)
    r = {"st_sucesso": False, "qt_arquivo": 0, "qt_linha": 0, "qt_linha_rejeitada": 0, "qt_dia_recalculado": 0, "ds_erro": None}
    try:
        bronze.carregar(lake, origem)
        arquivos = pendentes(lake)
        r["qt_arquivo"] = len(arquivos)
        if arquivos:
            s = silver.processar(lake, arquivos)
            r.update(qt_linha=s["qt_linha"], qt_linha_rejeitada=s["qt_linha_rejeitada"], qt_dia_recalculado=len(s["dias"]))
            gold.processar(lake, s["dias"])
        testes = qualidade.testar(lake)
        if arquivos:
            # só agora o arquivo é dado como concluído: se algo falhar antes, a próxima execução retoma daqui
            lake.acrescentar(lake.spark.createDataFrame([(a,) for a in arquivos], "ds_arquivo_origem string"), ARQUIVOS)
        r["st_sucesso"] = True
        return {**r, "testes": testes}
    except Exception as erro:
        r["ds_erro"] = f"{type(erro).__name__}: {erro}"[:500]
        raise
    finally:
        r["qt_segundo"] = round((datetime.now(timezone.utc) - inicio).total_seconds())
        lake.acrescentar(lake.spark.createDataFrame([{**r, "ts_inicio_utc": inicio}], ESQUEMA_EXECUCAO), EXECUCOES)


def relatorio(lake: Lakehouse, r: dict) -> str:
    """Resumo da execução em Markdown, exibido na página do GitHub Actions."""
    num = lambda v: f"{v:,.0f}".replace(",", ".")
    pct = lambda v: f"{100 * v:.1f}%".replace(".", ",")
    mes = lake.ler("tb_gold_desempenhos_mensais")
    ultimo = mes.where("st_mes_fechado").agg({"dt_mes": "max"}).first()[0]
    linhas = ["# Pipeline de vendas", "", "| Arquivos | Linhas | Rejeitadas | Dias recalculados |", "|---|---|---|---|",
              f"| {r['qt_arquivo']} | {num(r['qt_linha'])} | {r['qt_linha_rejeitada']} | {r['qt_dia_recalculado']} |", "",
              "## Testes de qualidade", "", "| Teste | Problemas |", "|---|---|", *[f"| {n} | {q} |" for n, q in r["testes"].items()]]
    if ultimo:
        linhas += ["", f"## Último mês fechado: {ultimo:%m/%Y} (dados simulados)", "", "| Loja | Receita (R$) | Meta | Margem | Cancelamento |", "|---|---|---|---|---|"]
        linhas += [f"| {l.nm_loja} | {num(l.vl_receita_brl)} | {pct(l.pc_atingimento_meta)} | {pct(l.pc_margem)} | {pct(l.pc_cancelamento)} |"
                   for l in mes.where(mes.dt_mes == ultimo).orderBy("pc_atingimento_meta").collect()]
    return "\n".join(linhas) + "\n"


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--origem", default=RAIZ / "dados/origem")
    p.add_argument("--lakehouse", default=RAIZ / "lakehouse")
    p.add_argument("--saida", type=Path, default=RAIZ / "saida")
    a = p.parse_args()
    lake = Lakehouse(criar_sessao(), a.lakehouse)
    texto = relatorio(lake, executar(lake, a.origem))
    a.saida.mkdir(parents=True, exist_ok=True)
    (a.saida / "relatorio.md").write_text(texto, encoding="utf-8")
    for tabela in ("tb_gold_vendas_diarias", "tb_gold_desempenhos_mensais", EXECUCOES):
        df = lake.ler(tabela)
        df = df.orderBy(*[c for c in ("dt_venda", "dt_mes", "id_loja_fk", "nm_categoria", "ts_inicio_utc") if c in df.columns])
        with open(a.saida / f"{tabela}.csv", "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows([df.columns, *df.collect()])
    painel.publicar(lake, a.saida / "painel")
    print(texto)
