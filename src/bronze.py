"""Bronze: copia os arquivos novos, sem corrigir nada."""
from pathlib import Path

from pyspark.sql import functions as F

from comum import Lakehouse

TABELA = "tb_bronze_vendas"
ESQUEMA = ("numero_venda string, data_hora_venda string, loja string, produto string, "
           "quantidade string, valor_unitario string, situacao string, atualizado_em string")


def carregar(lake: Lakehouse, origem) -> int:
    """Lê só os arquivos que ainda não estão na bronze. Devolve quantos entraram."""
    ja_lidos = {l.ds_arquivo_origem for l in lake.ler(TABELA).select("ds_arquivo_origem").distinct().collect()} if lake.existe(TABELA) else set()
    novos = [str(a) for a in sorted(Path(origem).glob("vendas_*.csv")) if a.name not in ja_lidos]
    if novos:
        # tudo entra como texto: um valor inesperado não pode derrubar a carga
        df = (lake.spark.read.csv(novos, sep=";", header=True, schema=ESQUEMA)
              .withColumn("ds_arquivo_origem", F.element_at(F.split(F.input_file_name(), "/"), -1))
              .withColumn("ts_ingestao_utc", F.current_timestamp()))
        lake.acrescentar(df, TABELA)
    return len(novos)
