"""Kaplan-Meier em meses de idade, em Spark: só agrega, nunca traz empresa para a memória."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from . import esquema as E

MINIMO = 30
LEI_90_DIAS = "2021-08-26"


def desfecho(prata: DataFrame, corte: str, leitura: str, omissao_meses: int | None = None) -> DataFrame:
    """Uma linha por empresa: idade em meses e se morreu (1) ou só parou de ser observada (0).

    Sem `omissao_meses`, o recuo segue a lei da data: dois anos sem declarar até 26/08/2021 e 90 dias depois
    (Lei 9.430/1996, art. 81, antes e depois da Lei 14.195/2021).
    """
    if leitura not in ("cadastro", "atividade", "sem_limpezas"):
        raise ValueError(leitura)
    baixada, inapta, omissa = F.col("situacao") == "08", F.col("situacao") == "04", F.col("motivo").isin(*E.OMISSAO)
    meses = F.lit(omissao_meses) if omissao_meses is not None else F.when(F.col("desde") <= F.lit(LEI_90_DIAS).cast("date"), 24).otherwise(3)
    recuo = F.greatest("inicio", F.add_months("desde", -meses))
    fim = F.to_date(F.lit(corte))
    if leitura == "cadastro":
        morreu, quando = baixada, F.when(baixada, F.col("desde"))  # inapta segue aberta no papel até a foto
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
