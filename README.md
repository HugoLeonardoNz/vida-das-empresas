# Quanto tempo vive uma empresa?

![ci](https://github.com/HugoLeonardoNz/vida-das-empresas/actions/workflows/ci.yml/badge.svg)

Sobrevivência das empresas brasileiras, com o cadastro inteiro do CNPJ: 74.791.846 linhas, em Spark e Delta Lake.

Painel: **[hugonazario.com/empresas](https://hugonazario.com/empresas/)** · Autor: **Hugo Nazário**

[![Painel](docs/painel.png)](https://hugonazario.com/empresas/)

| Vivas cinco anos depois de abrir (abertas desde 2010) | MEI | Demais empresas |
|---|---:|---:|
| Pelo cadastro: data da baixa como está | 58,2% | 79,0% |
| **Pela atividade: quem parou de declarar deixa de contar quando parou** | **43,6%** | **71,2%** |
| Pela atividade, supondo cinco anos de omissão | 41,9% | 66,4% |
| Sem as limpezas: quem foi baixado por omissão sai da conta sem virar morte | 57,6% | 78,4% |

## O que o cadastro escondia

- **Data de baixa não é data de morte.** 5,4 milhões de empresas foram baixadas em três dias: 31/12/2008, 09/02/2015 e 01/02/2018. São limpezas da Receita.
- **6,3 milhões de empresas abertas desde 2010 estão inaptas.** Não foram fechadas, mas pararam de declarar.
- **2,96 milhões de CNPJs são de candidato a eleição.** Só entra natureza jurídica empresarial (2xx).
- **O código 67 parecia baixa comum.** É cancelamento de MEI por omissão, quase todo num dia. Só a base inteira mostrou; na amostra passou batido.

## Caminho do dado

```
Receita (21 arquivos zip por mês)
   │  vida/fonte.py: corta telefone, e-mail, endereço, nome fantasia e razão social (a do MEI traz nome e CPF)
   ▼
bronze   Delta, partição por mês; recarregar troca só aquele mês
   ▼
prata    tipos, quarentena com motivo; entrada = aceitas + quarentena, ou a carga para
   ▼
ouro     Kaplan-Meier por idade em meses, só agregado; grupo com menos de 30 não sai
   ▼
JSON ──► painel em React
```

`vida/camadas.py` também tem o histórico de mudanças entre fotos mensais (SCD2 por `MERGE`, idempotente), testado em CI. A publicação atual usa uma foto só, dezembro de 2026.

## Onde roda

A base inteira roda no GitHub Actions (`pipeline.yml`), em Spark local com 2 núcleos e 7 GB: bronze em 6 minutos, prata em 15, ouro em 4. Os arquivos são baixados em paralelo.

`databricks.yml` empacota o mesmo código como Asset Bundle. **Ainda não foi implantado num workspace.**

## Conferência

- **`tests/`**: 12 testes com Spark e Delta de verdade. Um deles simula 40 mil empresas com metade morrendo em cinco anos e exige que a conta encontre isso.
- **`auditoria.py`**: refaz contagens e curvas em DuckDB, com SQL próprio, sem usar nada de `vida/`. 110 de 110 conferências batem ([resultado](observabilidade/auditoria.json)).

## Limites

- O recuo da omissão segue a Lei 9.430/1996, art. 81: dois anos até 26/08/2021, 90 dias depois (Lei 14.195/2021). O tempo real entre parar e ser declarada inapta varia; por isso as quatro leituras.
- Não há comparação entre anos de abertura: a mudança de regra se misturaria com a realidade.
- Fechar não é falir. O cadastro não diz o motivo.
- "MEI" é quem entrou no regime em até 31 dias da abertura.

## Rodar

```
pip install -r requirements-dev.txt        # precisa de Java 17
python -m pytest -q
python -m vida.fonte 2026-12 data/csv      # baixa cerca de 7 GB
python -m vida 2026-12 2026-12-12 data/csv/2026-12 saida/ouro.json
pip install duckdb && python auditoria.py data/csv/2026-12 saida/ouro.json
```

Fonte: [Cadastro Nacional da Pessoa Jurídica](https://arquivos.receitafederal.gov.br/), Receita Federal, foto de 12/12/2026.
