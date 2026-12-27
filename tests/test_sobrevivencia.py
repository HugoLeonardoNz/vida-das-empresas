import math
import random
from datetime import date, timedelta

import pytest

from vida import sobrevivencia as S

CORTE = date(2026, 12, 12)


def tabela(spark, linhas):
    return spark.createDataFrame(linhas, "matriz string, situacao string, motivo string, inicio date, desde date, uf string")


def viva_em(t, meses):
    return [r.sobrevive for r in t.where(f"idade <= {meses}").orderBy("idade").collect()][-1]


def test_recupera_a_sobrevivencia_conhecida_mesmo_com_empresas_ainda_vivas(spark):
    r = random.Random(1)
    ls = []
    for _ in range(40_000):
        ini = CORTE - timedelta(days=r.randrange(1, 3650))
        fim = ini + timedelta(days=r.expovariate(math.log(2) / (5 * 365.25)))  # metade morre em 5 anos
        ls.append(("1", "08", "01", ini, fim, "MG") if fim <= CORTE else ("1", "02", "00", ini, ini, "MG"))
    t = S.tabela_de_vida(S.desfecho(tabela(spark, ls), str(CORTE), "cadastro"), ["uf"])
    assert viva_em(t, 59) == pytest.approx(0.5, abs=0.015)
    so_mortas = sorted((x[4] - x[3]).days / 365.25 for x in ls if x[1] == "08")
    assert so_mortas[len(so_mortas) // 2] < 3.5  # olhar só quem já fechou diria "metade dura menos de 3,5 anos"; são 5


def test_limpeza_em_lote_nao_vira_morte_naquele_dia(spark):
    ini, lote = date(2000, 1, 1), date(2008, 12, 31)
    ls = [("1", "08", "71", ini, lote, "SP")] * 50 + [("1", "02", "00", ini, ini, "SP")] * 50
    d = {k: S.desfecho(tabela(spark, ls), str(CORTE), k).where("situacao = '08'").first() for k in ("cadastro", "atividade", "sem_limpezas")}
    assert (d["cadastro"].idade, d["cadastro"].morreu) == (107, 1)
    assert (d["atividade"].idade, d["atividade"].morreu) == (83, 1)
    assert (d["sem_limpezas"].idade, d["sem_limpezas"].morreu) == (83, 0)


def test_inapta_so_esta_viva_no_papel(spark):
    ls = [("1", "04", "63", date(2015, 1, 1), date(2021, 1, 1), "SP")]
    papel = S.desfecho(tabela(spark, ls), str(CORTE), "cadastro").first()
    assert (papel.morreu, papel.idade) == (0, 143)  # até a foto, e não até virar inapta: a auditoria pegou esse erro
    assert S.desfecho(tabela(spark, ls), str(CORTE), "atividade").first().idade == 48


def test_recuo_segue_a_lei_da_data(spark):
    ls = [("1", "04", "63", date(2015, 1, 1), d, "SP") for d in (date(2021, 8, 1), date(2022, 1, 1))]
    assert sorted(r.idade for r in S.desfecho(tabela(spark, ls), str(CORTE), "atividade").collect()) == [55, 81]
    assert sorted(r.idade for r in S.desfecho(tabela(spark, ls), str(CORTE), "atividade", 60).collect()) == [19, 24]


def test_grupo_pequeno_nao_aparece_e_filial_nao_conta(spark):
    ls = [("1", "08", "01", date(2020, 1, 1), date(2021, 1, 1), "AC")] * 29 + [("2", "08", "01", date(2020, 1, 1), date(2021, 1, 1), "SP")] * 100
    assert S.tabela_de_vida(S.desfecho(tabela(spark, ls), str(CORTE), "cadastro"), ["uf"]).count() == 0


def test_todo_mundo_morto_da_zero(spark):
    ls = [("1", "08", "01", date(2020, 1, 1), date(2021, 1, 1), "SP")] * 40
    assert viva_em(S.tabela_de_vida(S.desfecho(tabela(spark, ls), str(CORTE), "cadastro"), ["uf"]), 999) == 0
