"""Sessão do Spark e acesso às tabelas Delta."""
from pathlib import Path

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession

RAIZ = Path(__file__).resolve().parents[1]
CADASTROS = {
    "lojas": "id_loja_pk int, nm_loja string, cd_uf string",
    "metas": "id_loja_fk int, no_mes int, vl_meta_brl decimal(14,2)",
    "produtos": "id_produto_pk int, nm_produto string, nm_categoria string, vl_custo_brl decimal(12,2), vl_lista_brl decimal(12,2)",
}


def criar_sessao() -> SparkSession:
    construtor = (
        SparkSession.builder.appName("pipeline-vendas").master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        # volume pequeno: poucas partições deixam a execução mais rápida
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(construtor).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class Lakehouse:
    """Pasta com as tabelas Delta. O nome da tabela indica a camada: tb_bronze_, tb_silver_, tb_gold_ ou tb_controle_."""

    def __init__(self, spark: SparkSession, pasta):
        self.spark, self.pasta = spark, Path(pasta)

    def caminho(self, tabela: str) -> str:
        return str(self.pasta / tabela.split("_")[1] / tabela)

    def existe(self, tabela: str) -> bool:
        return DeltaTable.isDeltaTable(self.spark, self.caminho(tabela))

    def ler(self, tabela: str) -> DataFrame:
        return self.spark.read.format("delta").load(self.caminho(tabela))

    def delta(self, tabela: str) -> DeltaTable:
        return DeltaTable.forPath(self.spark, self.caminho(tabela))

    def acrescentar(self, df: DataFrame, tabela: str):
        df.write.format("delta").mode("append").save(self.caminho(tabela))

    def substituir(self, df: DataFrame, tabela: str, onde: str):
        """Troca só as linhas que atendem à condição. Rodar de novo não duplica."""
        escrita = df.write.format("delta").mode("overwrite")
        if self.existe(tabela):
            escrita = escrita.option("replaceWhere", onde)
        escrita.save(self.caminho(tabela))

    def referencia(self, nome: str) -> DataFrame:
        return self.spark.read.csv(str(RAIZ / f"dados/referencia/{nome}.csv"), header=True, schema=CADASTROS[nome])


def lista_sql(valores) -> str:
    return ", ".join(f"'{v}'" for v in sorted(valores))
