-- Schema do Data Warehouse BanVic
-- Criado para suportar dados das fontes SQL e CSV

-- Criar schema dw se não existir
CREATE SCHEMA IF NOT EXISTS dw;

-- Tabela de agências (baseada na estrutura do banco fonte)
CREATE TABLE IF NOT EXISTS dw.agencias (
    cod_agencia INTEGER PRIMARY KEY,
    nome VARCHAR(255),
    endereco TEXT,
    cidade VARCHAR(255),
    uf CHAR(2),
    data_abertura DATE,
    tipo_agencia VARCHAR(10),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de clientes (baseada na estrutura do banco fonte)
CREATE TABLE IF NOT EXISTS dw.clientes (
    cod_cliente INTEGER PRIMARY KEY,
    primeiro_nome VARCHAR(255),
    ultimo_nome VARCHAR(255),
    email VARCHAR(255),
    tipo_cliente VARCHAR(2),
    data_inclusao TIMESTAMPTZ,
    cpfcnpj VARCHAR(18),
    data_nascimento DATE,
    endereco TEXT,
    cep VARCHAR(9),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de colaboradores (baseada na estrutura do banco fonte)
CREATE TABLE IF NOT EXISTS dw.colaboradores (
    cod_colaborador INTEGER PRIMARY KEY,
    primeiro_nome VARCHAR(255),
    ultimo_nome VARCHAR(255),
    email VARCHAR(255),
    cpf VARCHAR(14),
    data_nascimento DATE,
    endereco TEXT,
    cep VARCHAR(9),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de colaborador_agencia (baseada na estrutura do banco fonte)
CREATE TABLE IF NOT EXISTS dw.colaborador_agencia (
    cod_colaborador INTEGER,
    cod_agencia INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (cod_colaborador, cod_agencia)
);

-- Tabela de contas (baseada na estrutura do banco fonte)
CREATE TABLE IF NOT EXISTS dw.contas (
    num_conta BIGINT PRIMARY KEY,
    cod_cliente INTEGER,
    cod_agencia INTEGER,
    cod_colaborador INTEGER,
    tipo_conta VARCHAR(2),
    data_abertura TIMESTAMPTZ,
    saldo_total DECIMAL(15,2),
    saldo_disponivel DECIMAL(15,2),
    data_ultimo_lancamento TIMESTAMPTZ,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de propostas_credito (baseada na estrutura completa do banco fonte)       
CREATE TABLE IF NOT EXISTS dw.propostas_credito (
    cod_proposta INTEGER PRIMARY KEY,
    cod_cliente INTEGER,
    cod_colaborador INTEGER,
    data_entrada_proposta TIMESTAMPTZ,
    taxa_juros_mensal DECIMAL(10,4),
    valor_proposta DECIMAL(15,2),
    valor_financiamento DECIMAL(15,2),
    valor_entrada DECIMAL(15,2),
    valor_prestacao DECIMAL(15,2),
    quantidade_parcelas INTEGER,
    carencia INTEGER,
    status_proposta VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de transações (baseada no arquivo CSV)
CREATE TABLE IF NOT EXISTS dw.transacoes (
    cod_transacao INTEGER PRIMARY KEY,
    num_conta INTEGER,
    data_transacao TIMESTAMP,
    nome_transacao VARCHAR(50),
    valor_transacao DECIMAL(15,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Criar índices para performance
CREATE INDEX IF NOT EXISTS idx_clientes_email ON dw.clientes(email);
CREATE INDEX IF NOT EXISTS idx_clientes_cpfcnpj ON dw.clientes(cpfcnpj);
CREATE INDEX IF NOT EXISTS idx_transacoes_conta ON dw.transacoes(num_conta);
CREATE INDEX IF NOT EXISTS idx_transacoes_data ON dw.transacoes(data_transacao);
CREATE INDEX IF NOT EXISTS idx_colaborador_agencia_colaborador ON dw.colaborador_agencia(cod_colaborador);
CREATE INDEX IF NOT EXISTS idx_colaborador_agencia_agencia ON dw.colaborador_agencia(cod_agencia);
CREATE INDEX IF NOT EXISTS idx_agencias_uf ON dw.agencias(uf);
CREATE INDEX IF NOT EXISTS idx_propostas_status ON dw.propostas_credito(status_proposta);
CREATE INDEX IF NOT EXISTS idx_propostas_cliente ON dw.propostas_credito(cod_cliente);
CREATE INDEX IF NOT EXISTS idx_propostas_colaborador ON dw.propostas_credito(cod_colaborador);

-- Comentários nas tabelas
COMMENT ON TABLE dw.agencias IS 'Tabela de agências bancárias';
COMMENT ON TABLE dw.clientes IS 'Tabela de clientes do banco';
COMMENT ON TABLE dw.colaboradores IS 'Tabela de colaboradores';
COMMENT ON TABLE dw.colaborador_agencia IS 'Relacionamento entre colaboradores e agências';
COMMENT ON TABLE dw.contas IS 'Tabela de contas bancárias';
COMMENT ON TABLE dw.propostas_credito IS 'Tabela de propostas de crédito com todas as colunas';
COMMENT ON TABLE dw.transacoes IS 'Tabela de transações bancárias do arquivo CSV';
