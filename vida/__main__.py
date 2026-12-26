"""python -m vida <mes> <corte> <pasta dos csv> <saida.json>

No Databricks o `spark` já existe e as tabelas vão para o catálogo; fora dele, sobe um Spark local com Delta.
"""
from __future__ import annotations

import json
import os
import sys
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import camadas as C
from . import esquema as E
from . import sobrevivencia as S

DESDE = 2010
MARCOS = [12, 24, 36, 60, 84, 120, 180]


def sessao() -> SparkSession:
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        return SparkSession.builder.getOrCreate()
    from delta import configure_spark_with_delta_pip
    b = (SparkSession.builder.master("local[*]").config("spark.driver.memory", os.environ.get("VIDA_MEMORIA", "10g")).config("spark.sql.shuffle.partitions", 64)
         .config("spark.ui.enabled", False).config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    return configure_spark_with_delta_pip(b).getOrCreate()


def linhas(d: DataFrame) -> list[dict]:
    return [r.asDict() for r in d.collect()]


def marcos(t: DataFrame, grupos: list[str]) -> list[dict]:
    """Sobrevivência nas idades de interesse. Só aparece se a tabela alcança aquela idade."""
    m = t.sparkSession.createDataFrame([(x,) for x in MARCOS], "marco int")
    d = t.join(m, F.col("idade") < F.col("marco")).groupBy(*grupos, "marco").agg(
        F.max_by("sobrevive", "idade").alias("sobrevive"), F.max_by("em_risco", "idade").alias("em_risco"), F.max_by("variancia", "idade").alias("variancia"), F.max("idade").alias("ultima"))
    return linhas(d.where("ultima = marco - 1").drop("ultima").orderBy(*grupos, "marco"))


def main(mes: str, corte: str, pasta: str, saida: str) -> None:
    spark, tempos, t0 = sessao(), {}, time.time()

    def etapa(nome: str) -> None:
        nonlocal t0
        tempos[nome], t0 = round(time.time() - t0), time.time()
        print(f"{nome}: {tempos[nome]}s", flush=True)

    C.gravar_bronze(C.ler_fonte(spark, f"{pasta}/Estabelecimentos*", mes), "bronze_estabelecimentos", mes)
    C.gravar_bronze(C.ler_fonte(spark, f"{pasta}/Empresas*", mes, E.EMPRESA_PERMITIDAS), "bronze_empresas", mes)
    C.gravar_bronze(C.ler_fonte(spark, f"{pasta}/Simples*", mes, E.SIMPLES_PERMITIDAS), "bronze_mei", mes)
    etapa("bronze")
    foto = spark.table("bronze_estabelecimentos").where(F.col("mes") == mes)
    boa, ruim = C.tipar(foto)
    boa.write.format("delta").mode("overwrite").saveAsTable("prata_estabelecimentos")
    ruim.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable("quarentena")
    boa = spark.table("prata_estabelecimentos")
    C.empresas(boa, *(spark.table(f"bronze_{n}").where(F.col("mes") == mes) for n in ("empresas", "mei"))).write.format("delta").mode("overwrite").saveAsTable("prata_empresas")
    todas = spark.table("prata_empresas")
    etapa("prata")

    d = todas.where(F.col("ano") >= DESDE)
    out: dict = {"meta": {"mes": mes, "corte": corte, "desde": DESDE}, "marcos": MARCOS}
    out["contagem"] = {"lidas": foto.count(), "aceitas": boa.count(), "empresas": todas.count(), "estudadas": d.count(), "quarentena": linhas(spark.table("quarentena").groupBy("problema").count().orderBy("problema"))}
    if out["contagem"]["lidas"] != out["contagem"]["aceitas"] + sum(q["count"] for q in out["contagem"]["quarentena"]):
        raise RuntimeError("linha sumiu entre bronze e prata")
    out["situacao"] = linhas(d.groupBy("tipo", "situacao").count().orderBy("tipo", "situacao"))
    out["dias"] = linhas(todas.where("situacao = '08'").groupBy(F.col("desde").cast("string").alias("dia"), "motivo").count().orderBy(F.desc("count"), "dia").limit(12))
    out["baixas_ano"] = linhas(todas.where("situacao = '08' AND year(desde) >= 2005").groupBy(F.year("desde").alias("ano"), F.col("motivo").isin(*E.OMISSAO).alias("omissao")).count().orderBy("ano", "omissao"))
    curvas = []
    for nome, leitura, recuo in (("cadastro", "cadastro", None), ("atividade", "atividade", None), ("atividade_60", "atividade", 60), ("sem_limpezas", "sem_limpezas", None)):
        t = S.tabela_de_vida(S.desfecho(d, corte, leitura, recuo), ["tipo"])
        curvas += [r | {"leitura": nome} for r in linhas(t.where("idade <= 180").orderBy("tipo", "idade"))]
    out["curvas"] = curvas
    vida = S.desfecho(d, corte, "atividade").cache()
    for chave in ("ano", "divisao", "uf"):
        out[f"por_{chave}"] = marcos(S.tabela_de_vida(vida, ["tipo", chave]), ["tipo", chave])
    etapa("ouro")
    out["tempos"] = tempos
    with open(saida, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))


if __name__ == "__main__":
    main(*sys.argv[1:])
