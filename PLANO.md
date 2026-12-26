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
- Três leituras da morte, sempre lado a lado: **cadastro** (data da baixa como está), **atividade** (baixa por omissão e inapta recuadas pelo tempo de omissão exigido) e **sem limpezas** (baixas por omissão viram observação incompleta). A última é um teto: quem some para de declarar porque morreu, então ela superestima a vida. A distância entre elas é a incerteza publicada.
- O recuo da omissão não é fixo na conclusão: 24, 36 e 60 meses, porque o prazo legal mudou no tempo. Conferir na norma antes de publicar.
- MEI separado das demais empresas, sempre. Vem do arquivo do Simples; a razão social nunca é lida, porque a do MEI traz nome e CPF.
- Reabertura: vale a situação da última foto; o histórico mede quantas são.
- Quatro fotos (dezembro de 2023 a 2026), não as 44: respondem o mesmo e cabem na conta grátis. Viram histórico (SCD2), que mede reabertura e quanto tempo uma inapta leva até a baixa.

## Arquitetura (Databricks Free Edition, serverless)
bronze (Delta, só colunas permitidas) → prata (tipos, quarentena com motivo, SCD2 por MERGE idempotente) → ouro (tabela de vida agregada, célula com menos de 30 empresas suprimida) → JSON → painel em React.
Unity Catalog com comentário e etiqueta por coluna. Databricks Asset Bundle versionado; CI roda Spark e Delta locais e valida.
Limites aceitos: uso não comercial, 1 warehouse 2X-Small, 5 tarefas simultâneas, saída de internet restrita (arquivo sobe pela API para um Volume).

## Voltar atrás
Foto ruim: `RESTORE` da tabela Delta para a versão anterior à carga; a bronze troca só o mês. Painel: o JSON é versionado no git. Ambiente: `databricks bundle destroy`.

## Conferência
Auditoria em DuckDB no PC, com a base inteira e SQL próprio, contra o ouro do Databricks. Testes em população simulada com sobrevivência conhecida.

## Pronto quando
Base inteira rodada no Databricks, auditoria batendo, tempo e volume por etapa medidos, painel no site.

## Revisão do plano (Neon, 26/12/2026)
Entrou: menos fotos, MEI separado, teto declarado, recuo variável, volta atrás. Ficou de fora: fazer tudo em DuckDB. Seria mais barato e é o que a auditoria usa, mas o objetivo aqui também é mostrar Spark, Delta e governança em produção.
