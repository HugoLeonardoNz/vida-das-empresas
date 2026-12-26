"""Receita Federal → CSV em UTF-8, só com as colunas permitidas. Contato, endereço, nome e razão social são cortados aqui, antes de tudo.

    python -m vida.fonte 2026-12 data/csv [arquivo ...]
"""
from __future__ import annotations

import csv
import io
import os
import sys
import time
import urllib.error
import urllib.request
import zipfile
from base64 import b64encode
from pathlib import Path

from . import esquema as E

RAIZ = "https://arquivos.receitafederal.gov.br/public.php/webdav"
PASTA_PUBLICA = "YggdBLfdninEJX9"  # endereço do compartilhamento aberto da Receita, não é senha
ARQUIVOS = [f"Estabelecimentos{i}" for i in range(10)] + [f"Empresas{i}" for i in range(10)] + ["Simples"]
COLUNAS = {"Estabelecimentos": (E.FONTE, E.PERMITIDAS), "Empresas": (E.EMPRESA, E.EMPRESA_PERMITIDAS), "Simples": (E.SIMPLES, E.SIMPLES_PERMITIDAS)}


def baixar(mes: str, nome: str, destino: Path, tentativas: int = 6) -> None:
    """Baixa em pedaços e continua de onde parou."""
    req = {"Authorization": "Basic " + b64encode(f"{PASTA_PUBLICA}:".encode()).decode()}
    for t in range(tentativas):
        tem = destino.stat().st_size if destino.exists() else 0
        try:
            r = urllib.request.urlopen(urllib.request.Request(f"{RAIZ}/{mes}/{nome}.zip", headers={**req, "Range": f"bytes={tem}-"}), timeout=60)  # noqa: S310 endereço https fixo
            total = int(r.headers["Content-Range"].split("/")[1]) if r.status == 206 else int(r.headers["Content-Length"])
            with open(destino, "ab" if r.status == 206 else "wb") as f:
                while b := r.read(1 << 20):
                    f.write(b)
        except urllib.error.HTTPError as e:
            if e.code == 416 and e.headers.get("Content-Range", "").endswith(f"/{tem}"):
                return  # já estava inteiro
            if e.code == 416:
                destino.unlink()
            print(f"{nome}: tentativa {t + 1}: {e}", flush=True)
            time.sleep(5 * (t + 1))
            continue
        except OSError as e:
            print(f"{nome}: tentativa {t + 1}: {e}", flush=True)
            time.sleep(5 * (t + 1))
            continue
        if destino.stat().st_size == total:
            return
    raise RuntimeError(f"{nome} não baixou inteiro")


def enxugar(zipado: Path, nome: str, saida: Path) -> int:
    """Lê o zip em fluxo e grava só as colunas permitidas. Linha com número errado de colunas para a carga."""
    todas, quer = COLUNAS[nome.rstrip("0123456789")]
    pos = [todas.index(c) for c in quer]
    n, tmp = 0, saida.with_suffix(".tmp")
    with zipfile.ZipFile(zipado) as z, z.open(z.infolist()[0]) as f, open(tmp, "w", encoding="utf-8", newline="") as o:
        texto = io.TextIOWrapper(f, encoding="latin-1", newline="")
        escreve = csv.writer(o, delimiter=";", lineterminator="\n")
        for linha in csv.reader((x.replace("\0", "") for x in texto), delimiter=";"):
            if len(linha) != len(todas):
                raise ValueError(f"{nome}, linha {n + 1}: {len(linha)} colunas, esperadas {len(todas)}")
            escreve.writerow([linha[p].strip() for p in pos])
            n += 1
    os.replace(tmp, saida)
    return n


def main(mes: str, pasta: str, *nomes: str) -> None:
    d = Path(pasta) / mes
    d.mkdir(parents=True, exist_ok=True)
    for nome in nomes or ARQUIVOS:
        saida, z = d / f"{nome}.csv", d / f"{nome}.zip"
        if saida.exists():
            continue
        t = time.time()
        baixar(mes, nome, z)
        t2 = time.time()
        n = enxugar(z, nome, saida)
        z.unlink()
        print(f"{nome}: {n} linhas, baixou em {t2 - t:.0f}s, enxugou em {time.time() - t2:.0f}s", flush=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
