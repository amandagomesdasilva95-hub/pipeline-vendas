"""Silver: tipa, valida, separa os erros e guarda a versão mais recente de cada venda."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from comum import Lakehouse, lista_sql

TABELA = "tb_silver_vendas"
REJEITADAS = "tb_silver_vendas_rejeitadas"
LIMITE_REJEICAO = 0.10  # acima disso, a origem provavelmente mudou e a carga para


class OrigemInvalida(Exception):
    """Rejeição acima do limite."""


def tipar(bruto: DataFrame) -> DataFrame:
    """Renomeia e converte. O que não dá para converter vira nulo, e a validação trata."""
    situacao = F.lower(F.trim("situacao"))
    return bruto.select(
        F.trim("numero_venda").alias("id_venda_pk"),
        F.expr("try_cast(loja as int)").alias("id_loja_fk"),
        F.expr("try_cast(produto as int)").alias("id_produto_fk"),
        F.when(situacao == "cancelada", True).when(situacao.isin("concluída", "concluida"), False).alias("st_cancelada"),
        F.expr("try_cast(quantidade as int)").alias("qt_item"),
        F.expr("try_cast(replace(valor_unitario, ',', '.') as decimal(12,2))").alias("vl_unitario_brl"),
        F.expr("try_cast(data_hora_venda as date)").alias("dt_venda"),
        F.expr("try_cast(data_hora_venda as timestamp)").alias("ts_venda"),
        F.expr("try_cast(atualizado_em as timestamp)").alias("ts_atualizacao"),
        "ds_arquivo_origem",
    )


def validar(df: DataFrame, lojas: DataFrame, produtos: DataFrame) -> DataFrame:
    """Acrescenta ds_motivo_rejeicao, vazio quando a linha está correta."""
    df = (df.join(F.broadcast(lojas.select(F.col("id_loja_pk").alias("id_loja_fk"), F.lit(True).alias("tem_loja"))), "id_loja_fk", "left")
            .join(F.broadcast(produtos.select(F.col("id_produto_pk").alias("id_produto_fk"), F.lit(True).alias("tem_produto"))), "id_produto_fk", "left"))
    regras = {
        "venda sem número": F.coalesce(F.col("id_venda_pk"), F.lit("")) == "",
        "data inválida": F.col("ts_venda").isNull() | F.col("ts_atualizacao").isNull(),
        "loja não cadastrada": F.col("tem_loja").isNull(),
        "produto não cadastrado": F.col("tem_produto").isNull(),
        "quantidade inválida": F.coalesce(F.col("qt_item"), F.lit(0)) <= 0,
        "valor inválido": F.coalesce(F.col("vl_unitario_brl"), F.lit(0)) <= 0,
        "situação desconhecida": F.col("st_cancelada").isNull(),
    }
    motivos = F.concat_ws("; ", *[F.when(erro, F.lit(nome)) for nome, erro in regras.items()])
    return df.withColumn("ds_motivo_rejeicao", motivos).drop("tem_loja", "tem_produto")


def processar(lake: Lakehouse, arquivos: list[str]) -> dict:
    bruto = lake.ler("tb_bronze_vendas").where(F.col("ds_arquivo_origem").isin(arquivos))
    df = validar(tipar(bruto), lake.referencia("lojas"), lake.referencia("produtos")).cache()
    total, rejeitadas = df.count(), df.where("ds_motivo_rejeicao <> ''")
    qt_rejeitada = rejeitadas.count()
    if total and qt_rejeitada / total > LIMITE_REJEICAO:
        raise OrigemInvalida(f"{qt_rejeitada} de {total} linhas rejeitadas, acima do limite de {LIMITE_REJEICAO:.0%}")
    lake.substituir(rejeitadas, REJEITADAS, f"ds_arquivo_origem in ({lista_sql(arquivos)})")

    # a mesma venda pode chegar repetida ou em várias versões: fica a mais recente
    recente = Window.partitionBy("id_venda_pk").orderBy(F.col("ts_atualizacao").desc(), F.col("ds_arquivo_origem").desc())
    validas = (df.where("ds_motivo_rejeicao = ''").drop("ds_motivo_rejeicao")
                 .withColumn("ordem", F.row_number().over(recente)).where("ordem = 1").drop("ordem")
                 .withColumn("vl_total_brl", (F.col("qt_item") * F.col("vl_unitario_brl")).cast("decimal(14,2)"))
                 .select("id_venda_pk", "id_loja_fk", "id_produto_fk", "st_cancelada", "qt_item", "vl_unitario_brl", "vl_total_brl",
                         "dt_venda", "ts_venda", "ts_atualizacao", "ds_arquivo_origem"))
    if lake.existe(TABELA):
        (lake.delta(TABELA).alias("atual").merge(validas.alias("nova"), "atual.id_venda_pk = nova.id_venda_pk")
             .whenMatchedUpdateAll("nova.ts_atualizacao > atual.ts_atualizacao")  # versão atrasada não sobrescreve a mais nova
             .whenNotMatchedInsertAll().execute())
    else:
        lake.acrescentar(validas, TABELA)
    dias = [l.dt_venda for l in validas.select("dt_venda").distinct().collect()]
    df.unpersist()
    return {"qt_linha": total, "qt_linha_rejeitada": qt_rejeitada, "dias": dias}
