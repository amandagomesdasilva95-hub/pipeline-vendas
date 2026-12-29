-- 1 linha por mês e loja
with ultimo_dia as (
    select max(dt_venda) as dt_ultima_venda from tb_gold_vendas_diarias
),
mensal as (
    select
        cast(trunc(dt_venda, 'MM') as date) as dt_mes,
        id_loja_fk,
        sum(qt_venda)           as qt_venda,
        sum(qt_venda_cancelada) as qt_venda_cancelada,
        sum(vl_receita_brl)     as vl_receita_brl,
        sum(vl_custo_brl)       as vl_custo_brl
    from tb_gold_vendas_diarias
    group by all
)
select
    m.dt_mes,
    m.id_loja_fk,
    l.nm_loja,
    u.dt_ultima_venda >= last_day(m.dt_mes) as st_mes_fechado,  -- só compare com a meta quando for verdadeiro
    cast(m.qt_venda as bigint)              as qt_venda,
    cast(m.qt_venda_cancelada as bigint)    as qt_venda_cancelada,
    cast(m.vl_receita_brl as decimal(14, 2))                    as vl_receita_brl,
    cast(m.vl_receita_brl - m.vl_custo_brl as decimal(14, 2))   as vl_margem_brl,
    cast(t.vl_meta_brl as decimal(14, 2))                as vl_meta_brl,
    cast(try_divide(m.vl_receita_brl, m.qt_venda) as decimal(14, 2))                                as vl_ticket_med_brl,
    cast(try_divide(m.vl_receita_brl - m.vl_custo_brl, m.vl_receita_brl) as decimal(9, 4))          as pc_margem,
    cast(m.vl_receita_brl / t.vl_meta_brl as decimal(9, 4))                                  as pc_atingimento_meta,
    cast(try_divide(m.qt_venda_cancelada, m.qt_venda + m.qt_venda_cancelada) as decimal(9, 4))      as pc_cancelamento
from mensal m
join tb_referencia_lojas l on l.id_loja_pk = m.id_loja_fk
join tb_referencia_metas t on t.id_loja_fk = m.id_loja_fk and t.no_mes = month(m.dt_mes)
cross join ultimo_dia u
