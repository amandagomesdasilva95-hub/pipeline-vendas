"""Testes do pipeline com situações reais: reenvio, cancelamento, erro na origem e falha no meio da carga."""
import json
from datetime import date

import pytest

import gold
import painel
import pipeline
from comum import Lakehouse
from gerar_origem import CABECALHO, gerar
from silver import OrigemInvalida

COMPARADAS = ["tb_silver_vendas", "tb_silver_vendas_rejeitadas", "tb_gold_vendas_diarias", "tb_gold_desempenhos_mensais"]


def gravar(origem, dia, *linhas):
    texto = "\n".join(";".join(map(str, l)) for l in [CABECALHO, *linhas])
    (origem / f"vendas_{dia}.csv").write_text(texto + "\n", encoding="utf-8")


def venda(numero, dia="2026-07-01", loja=1, produto=101, quantidade=1, valor="100,00", situacao="Concluída", atualizado=None):
    return [numero, f"{dia} 10:00:00", loja, produto, quantidade, valor, situacao, atualizado or f"{dia} 10:00:00"]


def conteudo(lake, tabela):
    return sorted(map(str, lake.ler(tabela).collect()))


def receita(lake):
    return {str(l.dt_venda): float(l.v) for l in lake.ler("tb_gold_vendas_diarias").groupBy("dt_venda").agg({"vl_receita_brl": "sum"}).toDF("dt_venda", "v").collect()}


def test_mesmo_dia_gera_o_mesmo_arquivo(tmp_path):
    for pasta in ("a", "b"):
        gerar(date(2026, 7, 3), tmp_path / pasta)
    for arquivo in (tmp_path / "a").iterdir():
        assert arquivo.read_bytes() == (tmp_path / "b" / arquivo.name).read_bytes()


def test_carga_incremental_e_igual_a_carga_completa(spark, tmp_path, origem):
    aos_poucos, de_uma_vez = Lakehouse(spark, tmp_path / "a"), Lakehouse(spark, tmp_path / "b")
    for ate in (date(2026, 7, 30), date(2026, 7, 31), date(2026, 8, 1)):
        gerar(ate, origem, inicio=date(2026, 7, 28))
        pipeline.executar(aos_poucos, origem)
    pipeline.executar(de_uma_vez, origem)
    for tabela in COMPARADAS:
        assert conteudo(aos_poucos, tabela) == conteudo(de_uma_vez, tabela), tabela


def test_rodar_de_novo_nao_muda_nada(lake, origem):
    gravar(origem, "2026-07-01", venda("1"), venda("2"))
    pipeline.executar(lake, origem)
    antes = {t: conteudo(lake, t) for t in ["tb_bronze_vendas", *COMPARADAS]}
    assert pipeline.executar(lake, origem)["qt_arquivo"] == 0
    assert antes == {t: conteudo(lake, t) for t in antes}


def test_linha_reenviada_conta_uma_vez(lake, origem):
    gravar(origem, "2026-07-01", venda("1"), venda("1"))
    pipeline.executar(lake, origem)
    assert receita(lake) == {"2026-07-01": 100.0}


def test_cancelamento_corrige_o_dia_da_venda(lake, origem):
    gravar(origem, "2026-07-01", venda("1"), venda("2"))
    pipeline.executar(lake, origem)
    gravar(origem, "2026-07-02", venda("3", dia="2026-07-02"), venda("1", situacao="Cancelada", atualizado="2026-07-02 09:00:00"))
    pipeline.executar(lake, origem)
    assert receita(lake) == {"2026-07-01": 100.0, "2026-07-02": 100.0}


def test_versao_atrasada_nao_sobrescreve_a_mais_nova(lake, origem):
    gravar(origem, "2026-07-01", venda("1", situacao="Cancelada", atualizado="2026-07-01 18:00:00"))
    pipeline.executar(lake, origem)
    gravar(origem, "2026-07-02", venda("1"))
    pipeline.executar(lake, origem)
    assert receita(lake) == {"2026-07-01": 0.0}


def test_erros_sao_separados_com_o_motivo(lake, origem):
    ruins = {"91": dict(loja=99), "92": dict(produto=""), "93": dict(quantidade=-1), "94": dict(valor="0,00"), "95": dict(situacao="?")}
    gravar(origem, "2026-07-01", *[venda(str(i)) for i in range(60)], *[venda(n, **d) for n, d in ruins.items()],
           ["96", "31/02/2026", 1, 101, 1, "100,00", "Concluída", "2026-07-01 10:00:00"])
    pipeline.executar(lake, origem)
    motivos = {l.id_venda_pk: l.ds_motivo_rejeicao for l in lake.ler("tb_silver_vendas_rejeitadas").collect()}
    assert motivos == {"91": "loja não cadastrada", "92": "produto não cadastrado", "93": "quantidade inválida",
                       "94": "valor inválido", "95": "situação desconhecida", "96": "data inválida"}
    assert lake.ler("tb_silver_vendas").count() == 60


def test_excesso_de_erros_para_a_carga(lake, origem):
    gravar(origem, "2026-07-01", venda("1"), venda("2", loja=99))
    with pytest.raises(OrigemInvalida):
        pipeline.executar(lake, origem)
    assert not lake.existe("tb_silver_vendas")
    execucao = lake.ler("tb_controle_execucoes").first()
    assert not execucao.st_sucesso and "OrigemInvalida" in execucao.ds_erro


def test_falha_no_meio_e_retomada_na_proxima_execucao(lake, origem, monkeypatch):
    gravar(origem, "2026-07-01", venda("1"))
    with monkeypatch.context() as m:
        m.setattr(gold, "processar", lambda *_: (_ for _ in ()).throw(RuntimeError("queda simulada")))
        with pytest.raises(RuntimeError):
            pipeline.executar(lake, origem)
    assert pipeline.executar(lake, origem)["qt_arquivo"] == 1
    assert lake.ler("tb_bronze_vendas").count() == 1
    assert receita(lake) == {"2026-07-01": 100.0}


def test_painel_mostra_a_mesma_receita_da_gold(lake, origem, tmp_path):
    gravar(origem, "2026-07-01", venda("1"), venda("2", loja=5, valor="250,50"), venda("3", situacao="Cancelada"))
    pipeline.executar(lake, origem)
    painel.publicar(lake, tmp_path / "painel")
    vendas = json.loads((tmp_path / "painel/dados.json").read_text(encoding="utf-8"))["vendas"]
    receita_painel = sum(l[vendas["colunas"].index("vl_receita_brl")] for l in vendas["linhas"])
    assert receita_painel == sum(receita(lake).values()) == 350.5
    assert (tmp_path / "painel/index.html").exists()
