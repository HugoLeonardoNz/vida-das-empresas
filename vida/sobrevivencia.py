"""Kaplan-Meier em meses de idade, em Spark: só agrega, nunca traz empresa para a memória."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from . import esquema as E

MINIMO = 30


def desfecho(prata: DataFrame, corte: str, leitura: str, omissao_meses: int = 24) -> DataFrame:
    """Uma linha por empresa: idade em meses e se morreu (1) ou só parou de ser observada (0)."""
    if leitura not in ("cadastro", "atividade", "sem_limpezas"):
        raise ValueError(leitura)
    baixada, inapta, omissa = F.col("situacao") == "08", F.col("situacao") == "04", F.col("motivo").isin(*E.OMISSAO)
    recuo = F.greatest("inicio", F.add_months("desde", -omissao_meses))
    fim = F.to_date(F.lit(corte))
    if leitura == "cadastro":
        morreu, quando = baixada, F.col("desde")
    elif leitura == "atividade":
        morreu, quando = baixada | inapta, F.when(inapta | omissa, recuo).otherwise(F.col("desde"))
    else:
        # A limpeza diz que a empresa sumiu, não quando: até o começo da omissão ela conta, depois sai da conta.
        morreu, quando = baixada & ~omissa, F.when(inapta | (baixada & omissa), recuo).when(baixada, F.col("desde"))
    d = prata.where("matriz = '1' AND situacao <> '01'").withColumn("morreu", F.coalesce(morreu, F.lit(False)).cast("int"))
    d = d.withColumn("ate", F.least(F.coalesce(F.when(baixada | inapta, quando), fim), fim))
    return d.where(F.col("inicio") <= fim).withColumn("idade", F.floor(F.months_between("ate", "inicio")).cast("int"))


def tabela_de_vida(d: DataFrame, grupos: list[str]) -> DataFrame:
    """Vivas, mortes e sobrevivência por mês de idade. A saída do mês conta como em risco naquele mês."""
    n = d.groupBy(*grupos, "idade").agg(F.sum("morreu").alias("mortes"), F.count("*").alias("saidas"))
    futuro = Window.partitionBy(*grupos).orderBy(F.col("idade").desc()).rowsBetween(Window.unboundedPreceding, 0)
    passado = Window.partitionBy(*grupos).orderBy("idade").rowsBetween(Window.unboundedPreceding, 0)
    n = n.withColumn("em_risco", F.sum("saidas").over(futuro)).where(F.col("em_risco") >= MINIMO)
    fica = 1 - F.col("mortes") / F.col("em_risco")
    s = F.when(F.min(fica).over(passado) <= 0, 0.0).otherwise(F.exp(F.sum(F.log(F.when(fica > 0, fica))).over(passado)))
    return n.withColumn("sobrevive", s).withColumn("variancia", F.sum(F.col("mortes") / (F.col("em_risco") * F.greatest(F.col("em_risco") - F.col("mortes"), F.lit(1)))).over(passado))
