"""Bronze, prata e histórico. O mesmo código roda no Databricks e no Spark local dos testes."""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from . import esquema as E

ESQUEMA = StructType([StructField(c, StringType()) for c in E.FONTE])


def ler_fonte(spark: SparkSession, caminho: str, mes: str) -> DataFrame:
    """CSV da Receita → só as colunas permitidas, tudo como texto (CNPJ novo tem letra; número perderia zero e letra)."""
    return (spark.read.schema(ESQUEMA).options(sep=";", quote='"', escape='"', encoding="ISO-8859-1", mode="PERMISSIVE").csv(caminho)
            .select(*E.PERMITIDAS, F.lit(mes).alias("mes")))


def gravar_bronze(df: DataFrame, tabela: str, mes: str) -> None:
    """Troca só o mês: rodar de novo não duplica."""
    df.write.format("delta").mode("overwrite").option("replaceWhere", f"mes = '{mes}'").partitionBy("mes").saveAsTable(tabela)


def _data(c: str):
    return F.when(F.col(c).rlike(r"^[12][0-9]{7}$"), F.try_to_timestamp(F.col(c), F.lit("yyyyMMdd")).cast("date"))


def tipar(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(prata, quarentena). Toda linha sai por uma das duas portas; a quarentena diz por quê."""
    d = bronze.withColumn("inicio", _data("data_inicio")).withColumn("desde", _data("data_situacao"))
    d = d.withColumn("ordem_linha", F.row_number().over(
        Window.partitionBy("mes", "cnpj_basico", "cnpj_ordem").orderBy(F.col("desde").desc_nulls_last(), *[F.col(c) for c in E.ATRIBUTOS])))
    d = d.withColumn("problema", F.when(~F.coalesce(F.col("cnpj_basico").rlike("^[0-9A-Z]{8}$") & F.col("cnpj_ordem").rlike("^[0-9A-Z]{4}$"), F.lit(False)), "cnpj inválido")
                     .when(F.col("inicio").isNull(), "sem data de abertura")
                     .when(~F.coalesce(F.col("situacao").isin(*E.SITUACAO), F.lit(False)), "situação desconhecida")
                     .when((F.col("situacao") != "02") & F.col("desde").isNull(), "situação sem data")
                     .when(F.col("desde") < F.col("inicio"), "situação antes da abertura")
                     .when(F.col("inicio") > F.last_day(F.to_date(F.concat("mes", F.lit("-01")))), "aberta depois da foto")
                     .when(F.col("ordem_linha") > 1, "repetida"))
    d = d.drop("ordem_linha")
    return d.where("problema IS NULL").drop("problema"), d.where("problema IS NOT NULL")


def aplicar_foto(spark: SparkSession, prata: DataFrame, tabela: str, mes: str) -> None:
    """Foto mensal → histórico (SCD2). Reaplicar a mesma foto não muda nada; foto fora de ordem é recusada."""
    foto = prata.select("cnpj_basico", "cnpj_ordem", *E.ATRIBUTOS, F.xxhash64(*[F.coalesce(F.col(c), F.lit("∅")) for c in E.ATRIBUTOS]).alias("marca"))
    if not spark.catalog.tableExists(tabela):
        (foto.withColumn("valido_de", F.lit(mes)).withColumn("valido_ate", F.lit(None).cast("string"))
         .withColumn("vigente", F.lit(True)).write.format("delta").saveAsTable(tabela))
        return
    ultimo = spark.table(tabela).agg(F.max(F.greatest("valido_de", F.coalesce("valido_ate", "valido_de")))).first()[0]
    if mes < ultimo:
        raise ValueError(f"foto {mes} chegou depois de {ultimo}")
    atual = spark.table(tabela).where("vigente").select("cnpj_basico", "cnpj_ordem", F.col("marca").alias("marca_atual"))
    mudou = foto.join(atual, ["cnpj_basico", "cnpj_ordem"], "left").where("marca_atual IS NULL OR marca <> marca_atual")
    # Cada mudança entra duas vezes: uma casa com a linha vigente e a fecha, a outra não casa e vira a linha nova.
    fecha = mudou.where("marca_atual IS NOT NULL").withColumn("acao", F.lit("fecha"))
    abre = mudou.withColumn("acao", F.lit("abre"))
    novas = {c: f"n.{c}" for c in ["cnpj_basico", "cnpj_ordem", *E.ATRIBUTOS, "marca"]}
    (DeltaTable.forName(spark, tabela).alias("h").merge(
        fecha.unionByName(abre).alias("n"),
        "h.cnpj_basico = n.cnpj_basico AND h.cnpj_ordem = n.cnpj_ordem AND h.vigente AND n.acao = 'fecha'")
     .whenMatchedUpdate(set={"vigente": "false", "valido_ate": F.lit(mes)})
     .whenNotMatchedInsert(condition="n.acao = 'abre'", values={**novas, "valido_de": F.lit(mes), "valido_ate": F.lit(None).cast("string"), "vigente": "true"})
     .execute())
