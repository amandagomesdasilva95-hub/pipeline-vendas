<img src="imagens/faixa.png" width="100%" alt="Pipeline de vendas. Engenharia de dados com PySpark e Delta Lake.">

# Pipeline de vendas

[![Pipeline diário](https://github.com/amandagomesdasilva95-hub/pipeline-vendas/actions/workflows/pipeline.yml/badge.svg)](https://github.com/amandagomesdasilva95-hub/pipeline-vendas/actions/workflows/pipeline.yml)

Pipeline em PySpark e Delta Lake que recebe um arquivo de vendas por dia e entrega receita, margem, meta e cancelamento prontos para uso. Roda sozinho todos os dias, carrega só o que é novo e separa os registros com erro antes que cheguem ao indicador.

### [Abrir o painel de vendas](https://amandagomesdasilva95-hub.github.io/pipeline-vendas/)

[![Resumo do painel de vendas](imagens/painel.png)](https://amandagomesdasilva95-hub.github.io/pipeline-vendas/)

> **Todos os dados são simulados.** A rede de lojas é fictícia, e os padrões foram definidos no gerador de dados.

## Como funciona

```mermaid
flowchart LR
    O[Arquivo diário<br>CSV] --> B[Bronze<br>cópia fiel]
    B --> V{Validação}
    V -->|correta| S[Silver<br>versão mais recente<br>de cada venda]
    V -->|com erro| R[Rejeitadas<br>com o motivo]
    S --> G[Gold<br>por dia e por mês]
    G --> Q{Testes de<br>qualidade}
    Q -->|aprovado| C[Painel<br>atualizado]
    Q -->|reprovado| X[Carga falha<br>e avisa]
    C ~~~ E[" "]:::oculto ~~~ F[" "]:::oculto
    classDef oculto fill:none,stroke:none
```

| Problema real | Como o pipeline resolve |
|---|---|
| Refazer tudo todo dia é lento | Lê só os arquivos novos e recalcula só os dias afetados |
| A venda de ontem é cancelada hoje | `MERGE` atualiza a venda e corrige a receita do dia original |
| A origem reenvia a mesma linha | Fica uma versão por venda, a mais recente |
| Chega loja inexistente ou valor zerado | A linha vai para uma tabela de rejeitadas, com o motivo |
| A origem muda de formato | Mais de 10% de rejeição interrompe a carga |
| A execução cai no meio | O arquivo só é dado como concluído no fim, e a próxima execução retoma dali |

## Resultado de duas cargas

| Carga | Arquivos | Linhas | Rejeitadas | Dias recalculados |
|---|---|---|---|---|
| Histórico, de julho a 27/12/2026 | 180 | 19.967 | 369 | 180 |
| Dia 28/12/2026 | 1 | 154 | 1 | 8 |

A segunda carga recalculou 8 dias, e não 181: o próprio dia e os sete anteriores, que receberam cancelamentos.

## O que os dados mostram

De julho a novembro de 2026, meses já fechados:

| Loja | Receita | Meta atingida | Margem | Cancelamento |
|---|---|---|---|---|
| Loja Online | R$ 4,24 mi | 91,3% | 25,8% | 9,3% |
| Loja Praia | R$ 2,69 mi | 102,3% | 25,7% | 2,8% |
| Loja Norte | R$ 2,33 mi | 106,7% | 25,7% | 3,3% |
| Loja Serra | R$ 1,94 mi | 108,0% | 26,0% | 3,2% |
| Loja Centro | R$ 3,79 mi | 112,7% | 25,6% | 3,1% |

A Loja Online é a única abaixo da meta e cancela cerca de três vezes mais que as outras. Foram R$ 421 mil cancelados, 56% do valor cancelado na rede.

**Recomendação:** investigar o motivo dos cancelamentos da Loja Online antes de aumentar o investimento em vendas. A margem é parecida em todas as lojas, então o problema não está na rentabilidade de cada venda.

## Tabelas

| Tabela | Granularidade (1 linha por) | Conteúdo |
|---|---|---|
| `tb_bronze_vendas` | linha recebida | Tudo como texto, com arquivo de origem e hora da carga |
| `tb_silver_vendas` | venda | Dados com tipo definido e validados, na versão mais recente |
| `tb_silver_vendas_rejeitadas` | linha com erro | A linha e o motivo da rejeição |
| `tb_gold_vendas_diarias` | dia, loja e categoria | Vendas, receita, custo e cancelamentos |
| `tb_gold_desempenhos_mensais` | mês e loja | Meta, margem, ticket médio e cancelamento |
| `tb_controle_arquivos` | arquivo | Arquivos já concluídos |
| `tb_controle_execucoes` | execução | Volume, duração, sucesso e erro |

O prefixo da coluna indica o tipo da informação: `id_` chave, `nm_` nome, `st_` situação, `qt_` quantidade, `vl_` valor, `pc_` percentual, `dt_` data e `ts_` data e hora.

## Regras de cálculo

| Indicador | Regra |
|---|---|
| Receita | Quantidade × valor unitário das vendas não canceladas |
| Margem | (Receita − custo dos produtos) ÷ receita |
| Meta atingida | Receita ÷ meta do mês, só para comparar em mês fechado (`st_mes_fechado`) |
| Ticket médio | Receita ÷ vendas não canceladas |
| Cancelamento | Vendas canceladas ÷ total de vendas |

## Qualidade

- **6 testes nos dados, a cada carga:** por exemplo, nenhuma venda some entre a bronze e a silver, e a receita da gold é igual à da silver.
- **10 testes no código, antes de cada carga:** cancelamento tardio, reenvio, queda no meio da execução e outros. Um deles confirma que carregar aos poucos dá o mesmo resultado que carregar tudo de uma vez.

## Painel

O painel tem quatro páginas: resumo, produtos, cancelamentos e qualidade dos dados. Período e loja filtram todas elas. No mês em andamento, a meta é proporcional aos dias já carregados.

A última etapa do pipeline publica o painel, então ele mostra sempre os dados até o dia anterior.

## Execução diária

O GitHub Actions roda os testes e a carga todo dia, por volta das 6h17 de Brasília. Cada execução publica um [resumo com volume, testes e resultado](https://github.com/amandagomesdasilva95-hub/pipeline-vendas/actions/workflows/pipeline.yml) e as tabelas gold em CSV.

As tabelas ficam guardadas entre uma execução e outra. Quando uma regra muda ou essa cópia vence, o pipeline refaz tudo desde o início e chega ao mesmo resultado.

## Estrutura

| Arquivo | Conteúdo |
|---|---|
| [`src/gerar_origem.py`](src/gerar_origem.py) | Simula o sistema de vendas, com erros e cancelamentos |
| [`src/bronze.py`](src/bronze.py), [`src/silver.py`](src/silver.py), [`src/gold.py`](src/gold.py) | Uma etapa por arquivo |
| [`src/qualidade.py`](src/qualidade.py) | Testes nas tabelas prontas |
| [`src/painel.py`](src/painel.py), [`painel/`](painel/index.html) | Dados e páginas do painel |
| [`src/pipeline.py`](src/pipeline.py) | Ordem das etapas, registro da execução e resumo |
| [`src/comum.py`](src/comum.py) | Sessão do Spark e acesso às tabelas |
| [`sql/`](sql/) | Regras de negócio da gold |
| [`tests/`](tests/test_pipeline.py) | Testes do código |
| [`.github/workflows/pipeline.yml`](.github/workflows/pipeline.yml) | Agendamento |

## Como executar

Precisa de Python 3.13 e Java 21.

```bash
pip install -r requirements.txt
python src/gerar_origem.py
python src/pipeline.py
python -m pytest
```

Para ver o painel no seu computador, rode `python -m http.server -d saida/painel` e abra `http://localhost:8000`.

## Limites

- O volume é pequeno, cerca de 110 linhas por dia. O desenho serve para volumes maiores, mas o desempenho não foi medido neles.
- As tabelas são lidas por pasta. No Databricks, o equivalente é usar o Unity Catalog e agendar com Lakeflow Jobs, o que não foi testado aqui.

## Tecnologias

PySpark, SQL, Delta Lake, pytest, JavaScript, GitHub Actions e GitHub Pages.
