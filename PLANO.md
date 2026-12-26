# Plano: quanto tempo vive uma empresa no Brasil?

**Pergunta:** de cada 100 empresas abertas, quantas estão vivas depois de 1, 3, 5 e 10 anos, por setor, estado e ano de abertura?
**Quem usa:** quem dá crédito, vende para pequena empresa ou escolhe onde abrir.
**Fonte:** Cadastro CNPJ da Receita Federal, fotos mensais de mai/2023 a dez/2026, cerca de 5,5 GB compactados cada.

## O que a EDA mostrou (arquivo Estabelecimentos1, dez/2026, 4,75 milhões de linhas)
1. Data de baixa não é data de morte. Em 31/12/2008, 355 mil baixas num dia (motivo 71); em 01/02/2018, 137 mil (67); em 09/02/2015, 97 mil (73). São limpezas cadastrais.
2. 829 mil inaptas: não baixadas, mas sem declarar. Contar como vivas infla a sobrevivência.
3. Picos de baixa "voluntária" em 31/12/2012, 31/12/2016 e 28/02/2021 (cerca de 50 mil cada): também parecem lote. A investigar.
4. Os arquivos não são amostra aleatória: o 1 quase não tem empresa aberta depois de 2021. Só a base inteira responde.
5. Desde jul/2026 o CNPJ pode ter letras: chave é texto, nunca número.
6. A base traz telefone, e-mail e endereço. Eles são descartados na leitura, antes de subir para a nuvem.

## Método
- Unidade: empresa (matriz). Sobrevivência por Kaplan-Meier em meses de idade; quem segue ativo entra como observação incompleta, não como sobrevivente eterno.
- Três leituras da morte, sempre lado a lado: **cadastro** (data da baixa como está), **atividade** (baixa por omissão e inapta recuadas pelo tempo de omissão exigido) e **sem limpezas** (baixas em lote viram observação incompleta na data). A distância entre elas é a incerteza publicada.
- Fotos mensais viram histórico (SCD2): mede reabertura e quanto tempo uma inapta leva até a baixa.

## Arquitetura (Databricks Free Edition, serverless)
bronze (Delta, só colunas permitidas) → prata (tipos, quarentena com motivo, SCD2 por MERGE idempotente) → ouro (tabela de vida agregada, célula com menos de 30 empresas suprimida) → JSON → painel em React.
Unity Catalog com comentário e etiqueta por coluna. Databricks Asset Bundle versionado; CI roda Spark e Delta locais e valida.
Limites aceitos: uso não comercial, 1 warehouse 2X-Small, 5 tarefas simultâneas, saída de internet restrita (arquivo sobe pela API para um Volume).

## Conferência
Auditoria em DuckDB no PC, com a base inteira e SQL próprio, contra o ouro do Databricks. Testes em população simulada com sobrevivência conhecida.

## Pronto quando
Base inteira rodada no Databricks, auditoria batendo, tempo e volume por etapa medidos, painel no site.
