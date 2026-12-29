"""Simula o sistema de vendas: um arquivo CSV por dia, com os defeitos comuns de uma origem real.

A semente é a própria data. O mesmo dia gera sempre o mesmo arquivo, em qualquer máquina.
"""
import argparse
import csv
import random
from datetime import date, datetime, time, timedelta
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
INICIO = date(2026, 7, 1)
CABECALHO = ["numero_venda", "data_hora_venda", "loja", "produto", "quantidade", "valor_unitario", "situacao", "atualizado_em"]
PESO_LOJA = {1: 24, 2: 15, 3: 17, 4: 13, 5: 31}
CANCELAMENTO = {1: 0.03, 2: 0.03, 3: 0.03, 4: 0.03, 5: 0.09}  # padrão simulado: a loja online cancela mais
PESO_PRODUTO = {101: 5, 102: 3, 103: 7, 104: 11, 105: 14, 106: 13, 107: 15, 108: 9, 109: 8, 110: 3, 111: 5, 112: 3, 113: 9}


def _produtos():
    with open(RAIZ / "dados/referencia/produtos.csv", encoding="utf-8") as f:
        return {int(p["id_produto_pk"]): float(p["vl_lista_brl"]) for p in csv.DictReader(f)}


def _valor(v):
    return f"{v:.2f}".replace(".", ",")  # a origem usa vírgula decimal


def vendas_do_dia(dia, precos):
    """Vendas corretas do dia e a data em que cada uma será cancelada (ou None)."""
    r = random.Random(f"vendas-{dia}")
    volume = 85 * (1.35 if dia.weekday() == 5 else 0.7 if dia.weekday() == 6 else 1) * (1.6 if dia.month in (11, 12) else 1)
    for n in range(1, round(r.gauss(volume, 7)) + 1):
        loja = r.choices(list(PESO_LOJA), PESO_LOJA.values())[0]
        produto = r.choices(list(PESO_PRODUTO), PESO_PRODUTO.values())[0]
        quando = datetime.combine(dia, time(r.randint(8, 21), r.randint(0, 59), r.randint(0, 59)))
        venda = [f"{dia:%Y%m%d}{n:04d}", str(quando), loja, produto, r.choices([1, 2, 3], [84, 12, 4])[0],
                 _valor(precos[produto] * r.uniform(0.88, 1)), r.choice(["Concluída", "CONCLUIDA", "concluida "]), str(quando)]
        yield venda, dia + timedelta(days=r.randint(1, 7)) if r.random() < CANCELAMENTO[loja] else None


def linhas_do_arquivo(dia, precos):
    r = random.Random(f"defeitos-{dia}")
    linhas = [v for v, _ in vendas_do_dia(dia, precos)]
    # cancelamentos de dias anteriores chegam hoje, como nova versão da mesma venda
    for atras in range(1, 8):
        anterior = dia - timedelta(days=atras)
        if anterior >= INICIO:
            for venda, cancelada_em in vendas_do_dia(anterior, precos):
                if cancelada_em == dia:
                    linhas.append([*venda[:6], "Cancelada", f"{dia} 09:00:00"])
    linhas += [list(x) for x in r.sample(linhas, 2)]  # reenvio da mesma linha
    # registros com erro: vendas próprias, que não existem na lista correta
    for i, (campo, valor) in enumerate(r.sample([(1, "31/02/2026"), (2, 99), (3, ""), (4, -1), (5, "0,00")], r.randint(1, 3)), 1):
        ruim = list(linhas[0])
        ruim[0], ruim[campo] = f"{dia:%Y%m%d}9{i:03d}", valor
        linhas.append(ruim)
    r.shuffle(linhas)
    return linhas


def gerar(ate, destino, inicio=INICIO):
    """Grava os arquivos que ainda não existem. Devolve quantos foram criados."""
    destino, precos, novos = Path(destino), _produtos(), 0
    destino.mkdir(parents=True, exist_ok=True)
    dia = inicio
    while dia <= ate:
        arquivo = destino / f"vendas_{dia}.csv"
        if not arquivo.exists():
            with open(arquivo, "w", newline="", encoding="utf-8") as f:
                csv.writer(f, delimiter=";").writerows([CABECALHO, *linhas_do_arquivo(dia, precos)])
            novos += 1
        dia += timedelta(days=1)
    return novos


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--ate", type=date.fromisoformat, default=date.today() - timedelta(days=1), help="último dia (padrão: ontem)")
    p.add_argument("--destino", default=RAIZ / "dados/origem")
    a = p.parse_args()
    print(f"{gerar(a.ate, a.destino)} arquivos novos em {a.destino}")
