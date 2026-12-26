"""Contrato da fonte. A posição define a coluna: o arquivo da Receita não tem cabeçalho."""
FONTE = ("cnpj_basico cnpj_ordem cnpj_dv matriz nome_fantasia situacao data_situacao motivo cidade_exterior pais data_inicio cnae cnae_secundario "
         "tipo_logradouro logradouro numero complemento bairro cep uf municipio ddd1 telefone1 ddd2 telefone2 ddd_fax fax email situacao_especial data_situacao_especial").split()
# Só isto entra na bronze. Contato, endereço e nome fantasia ficam na fonte: não respondem à pergunta e identificam gente.
PERMITIDAS = ["cnpj_basico", "cnpj_ordem", "matriz", "situacao", "data_situacao", "motivo", "data_inicio", "cnae", "uf", "municipio"]
SITUACAO = {"01": "nula", "02": "ativa", "03": "suspensa", "04": "inapta", "08": "baixada"}
# Parou de declarar; a Receita é que encerrou. O 67 ("registro cancelado") é quase todo de MEI e de um dia só, 01/02/2018.
OMISSAO = ["63", "66", "67", "71", "73"]
ATRIBUTOS = ["matriz", "situacao", "data_situacao", "motivo", "data_inicio", "cnae", "uf", "municipio"]

EMPRESA = "cnpj_basico razao_social natureza qualificacao capital porte ente".split()
EMPRESA_PERMITIDAS = ["cnpj_basico", "natureza", "porte"]
SIMPLES = "cnpj_basico simples simples_de simples_ate mei mei_de mei_ate".split()
SIMPLES_PERMITIDAS = ["cnpj_basico", "mei", "mei_de", "mei_ate"]
