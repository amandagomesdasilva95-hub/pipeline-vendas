-- 1 linha por dia, loja e categoria
-- venda cancelada não entra na receita: aparece nas colunas de cancelamento
select
    v.dt_venda,
    v.id_loja_fk,
    p.nm_categoria,
    count_if(not v.st_cancelada)                                                      as qt_venda,
    count_if(v.st_cancelada)                                                          as qt_venda_cancelada,
    cast(coalesce(sum(v.vl_total_brl) filter (where not v.st_cancelada), 0) as decimal(14, 2))            as vl_receita_brl,
    cast(coalesce(sum(v.qt_item * p.vl_custo_brl) filter (where not v.st_cancelada), 0) as decimal(14, 2)) as vl_custo_brl,
    cast(coalesce(sum(v.vl_total_brl) filter (where v.st_cancelada), 0) as decimal(14, 2))                as vl_cancelado_brl
from tb_silver_vendas v
join tb_referencia_produtos p on p.id_produto_pk = v.id_produto_fk
group by all
