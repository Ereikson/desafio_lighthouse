---
marp: true
theme: default
paginate: true
header: 'BanVic ETL Pipeline'
footer: 'Desenvolvido por Ereikson Mendes - Indicium'
---

# 🏦 BanVic ETL Pipeline

**Pipeline de dados automatizado para processamento ETL**
**usando Apache Airflow**

![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.9.3-017CEE?style=flat-square&logo=apache-airflow) ![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791?style=flat-square&logo=postgresql) ![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker)

---

## 📋 Sumário

1. **Requisitos do Projeto**
2. **Sobre o Projeto** 
3. **Arquitetura**
4. **Como Executar**
5. **Executando a DAG**
6. **Monitoramento**
7. **Estrutura do Projeto**
8. **Informações Técnicas**

---

## 📋 Requisitos Funcionais

✅ **Orquestrador**: Apache Airflow 2.9.3
✅ **Idempotência**: Operações UPSERT 
✅ **Extratividade Completa**: Todos os dados
✅ **Formato de Saída**: CSV no FileSystem
✅ **Paralelismo**: Extrações simultâneas
✅ **Dependência Condicional**: Carregamento após extrações
✅ **Agendamento**: Execução diária às 04:35
✅ **Reprodutibilidade**: Docker Compose

---

## 📊 Padrão de Nomenclatura

**Estrutura Implementada:**
```
data/
├── 2025-09-08/                  # <ano>-<mês>-<dia>
│   ├── fonte-sql/               # <fonte-de-dados>
│   │   ├── agencias.csv
│   │   ├── clientes.csv
│   │   ├── colaboradores.csv
│   │   ├── colaborador_agencia.csv
│   │   ├── contas.csv
│   │   └── propostas_credito.csv
│   └── csv/                     # <fonte-de-dados>
│       └── transacoes.csv
```

---

## 🎯 Sobre o Projeto

O **BanVic ETL Pipeline** é uma solução de ETL automatizada que processa dados bancários usando Apache Airflow.

**Pipeline**: extrai dados de bancos PostgreSQL e arquivos CSV, transforma e carrega tudo em um Data Warehouse estruturado.

---

## ✨ Características Principais

🕐 **Agendamento Automático**: Execução diária às 04:35

⚡ **Processamento Paralelo**: Extrações SQL e CSV simultâneas

🔄 **Operações Idempotentes**: UPSERT seguro com controle de versão

📊 **Monitoramento**: Interface web Airflow com logs detalhados

⚡ **Performance**: Carregamento otimizado com PostgreSQL COPY

---

## 🏗️ Componentes da Arquitetura

| Componente | Porta | Descrição |
|------------|-------|-----------|
| **Airflow WebUI** | 8080 | Interface de monitoramento |
| **Source Database** | 5433 | PostgreSQL com dados fonte |
| **Data Warehouse** | 5434 | PostgreSQL de destino |
| **Airflow Database** | 5432 | Metadados do Airflow |

---

## 📊 Fluxo do Pipeline

```
1. [garantir_schema_dw]
   Cria estrutura do Data Warehouse
         ↓
2. [extrair_dados_sql] + [extrair_dados_csv]
   Extrações paralelas
         ↓
3. [carregar_no_dw]
   Carrega dados no DW com UPSERT
```

---

## 🚀 Pré-requisitos

🐳 **Docker** e **Docker Compose**
💾 **8GB RAM** disponível  
💿 **5GB** espaço em disco

---

## ⚡ Execução Simples

**1. Abra o terminal** no diretório do projeto

**2. Execute o comando:**
```bash
docker-compose up -d
```

**3. Aguarde ~2 minutos** para inicialização completa

**4. Acesse o Airflow**: http://localhost:8080
- **Usuário**: `admin`
- **Senha**: `admin`

---

## 🔧 Verificação da Instalação

```bash
# Verificar containers
docker ps

# Verificar logs se necessário  
docker-compose logs -f
```

**Containers esperados:**
✅ airflow-webserver (porta 8080)
✅ airflow-scheduler
✅ source-db (porta 5433)
✅ dw-db (porta 5434)
✅ airflow-db (porta 5432)

---

## 📊 Acesso ao Airflow

**1. Abra**: http://localhost:8080
**2. Login**: admin / admin  
**3. Localize**: `pipeline_banvic_etl`

---

## ▶️ Execução Manual

**Via Interface Web:**
1. Clique no botão **▶️** ao lado da DAG
2. Confirme a execução

**Via Linha de Comando:**
```bash
docker exec banvic_project_v3-airflow-scheduler-1 \
  airflow dags trigger pipeline_banvic_etl
```

---

## 📈 Tasks do Pipeline

| Task | Descrição | Duração |
|------|-----------|---------|
| **garantir_schema_dw** | Cria tabelas no DW | ~0.5s |
| **extrair_dados_sql** | Extrai PostgreSQL | ~0.8s |
| **extrair_dados_csv** | Processa CSV | ~0.5s |
| **carregar_no_dw** | Carrega no DW | ~4.3s |

---

## 📊 Volume de Dados Processados

📊 **Agências**: ~10 registros
👥 **Clientes**: ~998 registros  
🤝 **Colaboradores**: ~100 registros
💳 **Contas**: ~998 registros
💰 **Propostas**: ~1.995 registros
💳 **Transações**: ~71.921 registros

**Total: ~76.000 registros**

---

## 📊 Interface do Airflow

**Grid View:**
- Status em tempo real de cada task
- Histórico de execuções  
- Logs detalhados

**Graph View:**
- Visualização do fluxo da DAG
- Dependências entre tasks

---

## 📋 Logs via Terminal

```bash
# Logs gerais do scheduler
docker logs banvic_project_v3-airflow-scheduler-1 --tail 50

# Testar uma task específica
docker exec banvic_project_v3-airflow-scheduler-1 \
  airflow tasks test pipeline_banvic_etl carregar_no_dw 2025-09-08

# Verificar estado da DAG
docker exec banvic_project_v3-airflow-scheduler-1 \
  airflow dags state pipeline_banvic_etl 2025-09-08
```

---

## 📁 Estrutura do Projeto

```
banvic_project_v3/
├── airflow/
│   ├── dags/
│   │   └── banvic_dag.py         # DAG principal
│   ├── include/sql/
│   │   └── dw_schema.sql         # Schema do DW
│   └── requirements.txt
├── data/
│   ├── 2025-09-08/              # Dados processados
│   └── input/                   # Arquivos de entrada
├── sql/
│   └── banvic.sql               # Dados iniciais
├── .env                         # Configurações
├── docker-compose.yml           # Containers
└── README.md
```

---

## 📄 Tecnologias Utilizadas

**Stack Principal:**
- Apache Airflow 2.9.3
- PostgreSQL 16
- Python 3.12
- Docker Compose

---

## ⏰ Configurações de Execução

**Agendamento:**
- Execução: Diária às 04:35 (America/Sao_Paulo)
- Retry: Automático em caso de falha
- Timeout: 30 minutos por task

**Data Warehouse:**
- Schema: `dw`
- Tabelas: 7 principais
- Estratégia: UPSERT com created_at/updated_at
- Índices: Otimizados para consultas

---

## 🚀 Conclusão

**Desenvolvido por Ereikson Mendes**
**para o desafio de Engenharia de Dados da Indicium**

✅ Pipeline ETL completo e automatizado
✅ Monitoramento em tempo real
✅ Processamento paralelo otimizado  
✅ Totalmente containerizado

**Obrigado!** 🎉