import zipfile

import pytest

from vida import camadas as C
from vida import esquema as E
from vida import fonte


def linha(basico="12345678", ordem="0001", **k):
    v = dict.fromkeys(E.FONTE, "") | {"cnpj_basico": basico, "cnpj_ordem": ordem, "matriz": "1", "situacao": "02", "data_situacao": "20200110",
                                      "motivo": "00", "data_inicio": "20200110", "cnae": "4711302", "uf": "MG", "municipio": "4123",
                                      "email": "pessoa@exemplo.test", "telefone1": "33334444", "nome_fantasia": "PÃO; \"BOM\""} | k
    return ";".join('"' + v[c].replace('"', '""') + '"' for c in E.FONTE)


def foto(spark, pasta, mes, linhas):
    """Passa pelo mesmo caminho da carga: zip em latin-1 → CSV enxuto → Spark."""
    z, p = pasta / f"{mes}.zip", pasta / f"{mes}.csv"
    with zipfile.ZipFile(z, "w") as f:
        f.writestr("K.ESTABELE", "\r\n".join(linhas).encode("latin-1"))
    assert fonte.enxugar(z, "Estabelecimentos1", p) == len(linhas)
    assert "exemplo.test" not in p.read_text("utf-8") and "33334444" not in p.read_text("utf-8")
    return C.ler_fonte(spark, str(p), mes)


def test_contato_nunca_entra_e_cnpj_com_letra_sobrevive(spark, tmp_path):
    d = foto(spark, tmp_path, "2026-12", [linha("00000191"), linha("1A2B3C4D")])
    assert d.columns == [*E.PERMITIDAS, "mes"]
    assert {r.cnpj_basico for r in d.collect()} == {"00000191", "1A2B3C4D"}
    assert C.tipar(d)[0].count() == 2


def test_toda_linha_sai_por_uma_porta_com_motivo(spark, tmp_path):
    ls = [linha("00000001"), linha("00000001"), linha("X"), linha("00000002", data_inicio="0"), linha("00000003", situacao="99"),
          linha("00000004", situacao="08", data_situacao=""), linha("00000005", situacao="08", data_situacao="20190101"),
          linha("00000006", data_inicio="20270101", data_situacao="20270101"), linha("00000007", data_inicio="20200231")]
    boa, ruim = C.tipar(foto(spark, tmp_path, "2026-12", ls))
    assert boa.count() == 1 and boa.count() + ruim.count() == len(ls)
    assert sorted(r.problema for r in ruim.collect()) == sorted(["repetida", "cnpj inválido", "sem data de abertura", "sem data de abertura", "situação desconhecida",
                                                                 "situação sem data", "situação antes da abertura", "aberta depois da foto"])


def test_recarregar_o_mes_nao_duplica_nem_apaga_os_outros(spark, tmp_path):
    for mes, n in (("2026-10", 2), ("2026-11", 3), ("2026-11", 3)):
        C.gravar_bronze(foto(spark, tmp_path, mes, [linha(f"0000000{i}") for i in range(n)]), "bronze_t", mes)
    assert {r.mes: r["count"] for r in spark.table("bronze_t").groupBy("mes").count().collect()} == {"2026-10": 2, "2026-11": 3}


def test_historico_guarda_a_mudanca_e_e_idempotente(spark, tmp_path):
    def aplica(mes, ls):
        C.aplicar_foto(spark, C.tipar(foto(spark, tmp_path, mes, ls))[0], "hist_t", mes)
    aplica("2026-10", [linha("00000001"), linha("00000002")])
    nov = [linha("00000001", situacao="04", data_situacao="20261105", motivo="63"), linha("00000002"), linha("00000003")]
    aplica("2026-11", nov)
    antes = sorted(map(tuple, spark.table("hist_t").collect()), key=str)
    aplica("2026-11", nov)
    assert sorted(map(tuple, spark.table("hist_t").collect()), key=str) == antes
    h = {(r.cnpj_basico, r.valido_de): (r.situacao, r.valido_ate, r.vigente) for r in spark.table("hist_t").collect()}
    assert h == {("00000001", "2026-10"): ("02", "2026-11", False), ("00000001", "2026-11"): ("04", None, True),
                 ("00000002", "2026-10"): ("02", None, True), ("00000003", "2026-11"): ("02", None, True)}
    with pytest.raises(ValueError):
        aplica("2026-10", nov)


def test_linha_com_coluna_a_mais_para_a_carga(tmp_path):
    with zipfile.ZipFile(tmp_path / "a.zip", "w") as f:
        f.writestr("K", (linha() + ';"extra"').encode("latin-1"))
    with pytest.raises(ValueError):
        fonte.enxugar(tmp_path / "a.zip", "Estabelecimentos1", tmp_path / "a.csv")


def test_so_empresa_conta_e_o_tipo_e_o_de_nascimento(spark, tmp_path):
    boa, _ = C.tipar(foto(spark, tmp_path, "2026-12", [linha(f"0000000{i}") for i in range(1, 5)]))
    cad = spark.createDataFrame([("00000001", "2135"), ("00000002", "2062"), ("00000003", "4090"), ("00000004", "2135")], "cnpj_basico string, natureza string")
    mei = spark.createDataFrame([("00000001", "20200110"), ("00000004", "20230101"), ("00000002", "")], "cnpj_basico string, mei_de string")
    d = {r.cnpj_basico: (r.tipo, r.ano, r.divisao) for r in C.empresas(boa, cad, mei).collect()}
    assert d == {"00000001": ("mei", 2020, "47"), "00000002": ("demais", 2020, "47"), "00000004": ("demais", 2020, "47")}
