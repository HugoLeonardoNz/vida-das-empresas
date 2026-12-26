"""Refaz o ouro por outro caminho e compara.

    python auditoria.py data/csv/2026-12 saida/ouro.json

DuckDB e SQL próprio, sem Spark e sem nada de vida/. A sobrevivência aqui sai da definição: para cada mês de
idade, quantas estavam em risco e quantas morreram, contadas direto. Sai com código 1 se algo não bater.
"""
from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path

import duckdb

RAIZ = Path(__file__).resolve().parent
RES: list[dict] = []


def confere(item: str, publicado: float, refeito: float, folga: float = 0.0) -> None:
    RES.append({"item": item, "publicado": publicado, "refeito": refeito, "folga": folga, "ok": refeito is not None and abs(publicado - refeito) <= folga + 1e-12})


def csv(pasta: str, nome: str, colunas: str) -> str:
    nomes = "{" + ", ".join(f"'{c}': 'VARCHAR'" for c in colunas.split()) + "}"
    return f"read_csv('{pasta}/{nome}*.csv', delim=';', header=false, quote='\"', escape='\"', columns={nomes})"


def main(pasta: str, ouro: str) -> int:
    pub = json.loads(Path(ouro).read_text(encoding="utf-8"))
    corte = date.fromisoformat(pub["meta"]["corte"]).isoformat()
    (RAIZ / "data").mkdir(exist_ok=True)
    con = duckdb.connect(config={"memory_limit": "6GB", "threads": 6, "temp_directory": str(RAIZ / "data" / "tmp"), "preserve_insertion_order": False})
    est, emp, sim = csv(pasta, "Estabelecimentos", "b o matriz sit dsit motivo dini cnae uf mun"), csv(pasta, "Empresas", "b nat porte"), csv(pasta, "Simples", "b mei de ate")
    # QUALIFY sem ORDER BY de propósito: a repetida é a mesma linha, tanto faz qual fica.
    con.execute(f"""CREATE TABLE e AS
        WITH m AS (SELECT b, min(try_strptime(de, '%Y%m%d'))::DATE AS virou FROM {sim} WHERE try_strptime(de, '%Y%m%d') >= DATE '1900-01-01' GROUP BY b),
        x AS (SELECT b, o, sit, motivo, cnae[1:2] AS divisao, uf, try_strptime(dini, '%Y%m%d')::DATE AS ini, try_strptime(dsit, '%Y%m%d')::DATE AS desde FROM {est} WHERE matriz = '1')
        SELECT x.*, CASE WHEN virou <= ini + 31 THEN 'mei' ELSE 'demais' END AS tipo, year(ini) AS ano
        FROM x JOIN {emp} n USING (b) LEFT JOIN m USING (b)
        WHERE n.nat[1:1] = '2' AND ini IS NOT NULL AND ini <= last_day(DATE '{corte}') AND sit IN ('01', '02', '03', '04', '08') AND (sit = '02' OR desde IS NOT NULL) AND (desde IS NULL OR desde >= ini)
        QUALIFY row_number() OVER (PARTITION BY b, o) = 1""")  # noqa: S608 caminhos e datas do próprio programa
    confere("linhas lidas", pub["contagem"]["lidas"], con.execute(f"SELECT count(*) FROM {est}").fetchone()[0])  # noqa: S608
    confere("empresas", pub["contagem"]["empresas"], con.execute("SELECT count(*) FROM e").fetchone()[0])
    confere("empresas estudadas", pub["contagem"]["estudadas"], con.execute("SELECT count(*) FROM e WHERE ano >= ?", [pub["meta"]["desde"]]).fetchone()[0])
    for s in pub["situacao"]:
        confere(f"situação {s['situacao']}, {s['tipo']}", s["count"], con.execute("SELECT count(*) FROM e WHERE ano >= ? AND sit = ? AND tipo = ?", [pub["meta"]["desde"], s["situacao"], s["tipo"]]).fetchone()[0])
    for x in pub["dias"][:5]:
        confere(f"baixas em {x['dia']}, motivo {x['motivo']}", x["count"], con.execute("SELECT count(*) FROM e WHERE sit = '08' AND desde = ? AND motivo = ?", [x["dia"], x["motivo"]]).fetchone()[0])

    omissa = "motivo IN ('63', '66', '67', '71', '73')"
    for leitura, recuo in (("cadastro", None), ("atividade", "lei"), ("atividade_60", 60), ("sem_limpezas", "lei")):
        meses = "CASE WHEN desde < DATE '2021-08-27' THEN 24 ELSE 3 END" if recuo == "lei" else str(recuo or 0)
        volta = f"greatest(ini, (desde - to_months({meses}))::DATE)"
        fim = {"cadastro": "CASE WHEN sit = '08' THEN desde END", "sem_limpezas": f"CASE WHEN sit = '04' OR (sit = '08' AND {omissa}) THEN {volta} WHEN sit = '08' THEN desde END"}.get(
            leitura, f"CASE WHEN sit = '04' OR (sit = '08' AND {omissa}) THEN {volta} WHEN sit = '08' THEN desde END")
        morte = {"cadastro": "sit = '08'", "sem_limpezas": f"sit = '08' AND NOT {omissa}"}.get(leitura, "sit IN ('04', '08')")
        con.execute(f"""CREATE OR REPLACE TABLE v AS SELECT tipo, ano, divisao, uf, ({morte}) AS morreu, datesub('month', ini, least(coalesce({fim}, DATE '{corte}'), DATE '{corte}')) AS idade
            FROM e WHERE sit <> '01' AND ano >= {int(pub['meta']['desde'])} AND ini <= DATE '{corte}'""")  # noqa: S608 expressões fixas acima
        quer = [(c["tipo"], None, None, c["idade"] + 1, c["sobrevive"]) for c in pub["curvas"] if c["leitura"] == leitura and c["idade"] + 1 in pub["marcos"]]
        if leitura == "atividade":
            for chave in ("ano", "divisao", "uf"):
                maiores = sorted(pub[f"por_{chave}"], key=lambda r: -r["em_risco"])[:12]
                quer += [(r["tipo"], chave, r[chave], r["marco"], r["sobrevive"]) for r in maiores]
        for tipo, chave, valor, marco, publicado in quer:
            filtro, args = ("AND " + chave + " = ?", [tipo, valor]) if chave else ("", [tipo])
            t = con.execute(f"SELECT idade, count(*), count(*) FILTER (morreu) FROM v WHERE tipo = ? {filtro} GROUP BY idade ORDER BY idade", args).fetchall()  # noqa: S608 coluna fixa
            risco, s = sum(r[1] for r in t), 1.0
            for idade, saem, mortes in t:
                if idade >= marco:
                    break
                s *= 1 - mortes / risco
                risco -= saem
            confere(f"{leitura}, {tipo}{f', {chave} {valor}' if chave else ''}: vivas aos {marco} meses", publicado, s, 0.002)
    for x in RES:
        print(f"{'ok   ' if x['ok'] else 'FALHA'} {x['item']:<58} publicado {x['publicado']:>16,.5f}   refeito {x['refeito']:>16,.5f}")
    bons = sum(x["ok"] for x in RES)
    print(f"\n{bons} de {len(RES)} conferências bateram")
    (RAIZ / "observabilidade").mkdir(exist_ok=True)
    (RAIZ / "observabilidade" / "auditoria.json").write_text(json.dumps({"feita_em": date.today().isoformat(), "conferencias": len(RES), "bateram": bons, "itens": RES}, ensure_ascii=False, indent=1), encoding="utf-8")
    return 0 if bons == len(RES) else 1


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
