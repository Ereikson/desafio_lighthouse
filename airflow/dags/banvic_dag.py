from __future__ import annotations
import os, csv, pathlib
from datetime import datetime
from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Configurações padrão da DAG
argumentos_padrao = {
    "owner": "banvic",
    "depends_on_past": False,
    "retries": 1
}

def garantir_schema_dw(**context):
    """Garante que o schema do Data Warehouse existe."""
    hook = PostgresHook(postgres_conn_id="DW_PG")
    
    try:
        print("🔄 Verificando conexão com o Data Warehouse...")
        # Testa a conexão primeiro
        hook.get_records("SELECT 1")
        print("✅ Conexão com DW estabelecida")
        
        # Carrega o schema do arquivo SQL
        caminho_arquivo = "/opt/airflow/include/sql/dw_schema.sql"
        print(f"📁 Carregando schema do arquivo: {caminho_arquivo}")
        
        if not os.path.exists(caminho_arquivo):
            raise FileNotFoundError(f"Arquivo de schema não encontrado: {caminho_arquivo}")
        
        with open(caminho_arquivo, "r", encoding="utf-8") as arquivo:
            conteudo_sql = arquivo.read()
            print(f"📋 Arquivo carregado com {len(conteudo_sql)} caracteres")
            
            # Executa o schema
            hook.run(conteudo_sql)
            
        print("✅ Schema DW criado com sucesso!")
        
        # Verifica se as tabelas foram criadas
        tabelas = hook.get_records("""
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'dw'
            ORDER BY table_name
        """)
        print(f"📊 Tabelas criadas no DW: {[t[0] for t in tabelas]}")
        
    except Exception as erro:
        print(f"❌ Erro detalhado ao criar schema: {str(erro)}")
        print(f"❌ Tipo do erro: {type(erro).__name__}")
        raise erro

def _criar_diretorio_saida(data_execucao: str, fonte: str) -> str:
    """Cria diretório de saída seguindo o padrão <ano>-<mes>-<dia>/<fonte>."""
    base = pathlib.Path(f"/opt/airflow/data/{data_execucao}/{fonte}")
    base.mkdir(parents=True, exist_ok=True)
    return str(base)

def extrair_dados_sql(**context):
    """Extrai dados das tabelas SQL para arquivos CSV."""
    data_execucao = context["ds"]
    diretorio_saida = _criar_diretorio_saida(data_execucao, "fonte-sql")
    
    # Conecta com o banco de dados fonte
    conexao_fonte = PostgresHook(postgres_conn_id="SOURCE_PG")
    
    # Busca todas as tabelas disponíveis
    tabelas = [linha[0] for linha in conexao_fonte.get_records("""
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema='public' AND table_type='BASE TABLE'
          AND table_name NOT LIKE 'pg_%' AND table_name NOT LIKE 'sql_%'
        ORDER BY table_name
    """)]
    
    print(f"📋 Tabelas encontradas: {tabelas}")
    
    # Extrai cada tabela para CSV
    for nome_tabela in tabelas:
        print(f"🔄 Extraindo tabela: {nome_tabela}")
        
        # Busca os cabeçalhos das colunas
        cabecalhos = [linha[0] for linha in conexao_fonte.get_records(f"""
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema='public' AND table_name='{nome_tabela}'
            ORDER BY ordinal_position
        """)]
        
        # Busca todos os dados da tabela
        dados = conexao_fonte.get_records(f"SELECT * FROM public.{nome_tabela}")
        
        # Escreve no arquivo CSV
        caminho_arquivo = os.path.join(diretorio_saida, f"{nome_tabela}.csv")
        with open(caminho_arquivo, "w", newline="", encoding="utf-8") as arquivo:
            escritor = csv.writer(arquivo)
            escritor.writerow(cabecalhos)
            escritor.writerows(dados)
        
        print(f"✅ Tabela {nome_tabela} extraída: {len(dados)} registros")

def extrair_dados_csv(**context):
    """Copia o arquivo CSV de transações para o diretório de processamento."""
    data_execucao = context["ds"]
    diretorio_saida = _criar_diretorio_saida(data_execucao, "csv")
    
    # Caminho do arquivo fonte
    caminho_fonte = "/opt/airflow/data/input/transacoes.csv"
    if not os.path.exists(caminho_fonte):
        raise FileNotFoundError(f"Arquivo transacoes.csv não encontrado em {caminho_fonte}")
    
    # Copia o arquivo para o diretório de processamento
    caminho_destino = os.path.join(diretorio_saida, "transacoes.csv")
    with open(caminho_fonte, "r", encoding="utf-8") as arquivo_origem:
        with open(caminho_destino, "w", encoding="utf-8") as arquivo_destino:
            arquivo_destino.write(arquivo_origem.read())
    
    print(f"✅ Arquivo transacoes.csv copiado para {caminho_destino}")

def _criar_tabela_temporaria(hook, nome_tabela, arquivo_csv):
    """Cria tabela temporária e carrega dados do CSV"""
    tabela_temp = f"temp_{nome_tabela}"
    
    print(f"🔄 Criando tabela temporária: {tabela_temp}")
    
    # Obter colunas do CSV
    import csv
    with open(arquivo_csv, 'r', encoding='utf-8') as f:
        reader = csv.reader(f)
        colunas_csv = next(reader)
    
    print(f"📋 Colunas do CSV: {colunas_csv}")
    
    # Criar tabela temporária apenas com as colunas do CSV
    hook.run(f"DROP TABLE IF EXISTS {tabela_temp}")
    
    # Obter definições das colunas da tabela original para as colunas que existem no CSV
    sql_colunas = f"""
        SELECT column_name, data_type, character_maximum_length, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema='dw' AND table_name='{nome_tabela}'
        AND column_name = ANY(%s)
        ORDER BY ordinal_position
    """
    
    definicoes_colunas = hook.get_records(sql_colunas, parameters=[colunas_csv])
    
    # Construir SQL de criação da tabela temporária
    colunas_sql = []
    for col_nome, data_type, max_length, is_nullable, col_default in definicoes_colunas:
        tipo_completo = data_type
        if max_length and data_type in ['character varying', 'varchar', 'char', 'character']:
            tipo_completo = f"{data_type}({max_length})"
        
        nullable = "NULL" if is_nullable == "YES" else "NOT NULL"
        default = f"DEFAULT {col_default}" if col_default else ""
        
        colunas_sql.append(f"{col_nome} {tipo_completo} {nullable} {default}".strip())
    
    sql_create = f"CREATE TABLE {tabela_temp} ({', '.join(colunas_sql)})"
    hook.run(sql_create)
    
    # Importar dados do CSV especificando as colunas
    colunas_str = ', '.join(colunas_csv)
    sql_copy = f"COPY {tabela_temp} ({colunas_str}) FROM STDIN WITH CSV HEADER"
    
    # Usar copy_expert com o arquivo como string filename
    hook.copy_expert(sql_copy, arquivo_csv)
    
    return tabela_temp

def _obter_colunas_tabela(hook: PostgresHook, nome_tabela: str):
    """Obtém a lista de colunas de uma tabela do DW."""
    return [linha[0] for linha in hook.get_records(f"""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema='dw' AND table_name='{nome_tabela}'
        ORDER BY ordinal_position
    """)]

def carregar_no_dw(**context):
    """Carrega todos os dados extraídos no Data Warehouse."""
    data_execucao = context["ds"]
    diretorio_base = pathlib.Path(f"/opt/airflow/data/{data_execucao}")
    
    print(f"🔄 Iniciando carregamento no DW para data: {data_execucao}")
    
    # Conecta com o Data Warehouse
    conexao_dw = PostgresHook(postgres_conn_id="DW_PG")
    
    # Mapa das chaves primárias das tabelas principais
    chaves_primarias = {
        "agencias": "cod_agencia",
        "clientes": "cod_cliente",
        "colaboradores": "cod_colaborador",
        "contas": "num_conta",
        "propostas_credito": "cod_proposta",
        "transacoes": "cod_transacao",
        "colaborador_agencia": None  # Tabela de relacionamento sem PK única
    }
    
    # Processa arquivos SQL extraídos
    diretorio_sql = diretorio_base / "fonte-sql"
    if diretorio_sql.exists():
        print("📁 Processando arquivos da fonte SQL...")
        
        for arquivo_csv in sorted(diretorio_sql.glob("*.csv")):
            nome_tabela = arquivo_csv.stem
            print(f"🔄 Processando tabela: {nome_tabela}")
            
            # Garante que a tabela destino existe
            try:
                colunas = _obter_colunas_tabela(conexao_dw, nome_tabela)
                print(f"📋 Colunas da tabela {nome_tabela}: {colunas}")
            except Exception as e:
                print(f"⚠️ Tabela {nome_tabela} não existe no DW, criando dinamicamente...")
                
                # Lê o CSV para descobrir as colunas
                import pandas as pd
                df = pd.read_csv(arquivo_csv, nrows=0)  # Só cabeçalhos
                definicoes_colunas = ", ".join([f'"{coluna}" TEXT' for coluna in df.columns])
                
                # Cria tabela genérica
                sql_create = f"CREATE TABLE IF NOT EXISTS dw.{nome_tabela} ({definicoes_colunas})"
                conexao_dw.run(sql_create)
                print(f"✅ Tabela {nome_tabela} criada dinamicamente")
                
                # Obtém as colunas novamente
                colunas = _obter_colunas_tabela(conexao_dw, nome_tabela)
            
            # Cria tabela temporária e carrega dados
            tabela_temp = _criar_tabela_temporaria(conexao_dw, nome_tabela, str(arquivo_csv))
            
            # Executa UPSERT se tem chave primária, senão faz replace completo
            chave_primaria = chaves_primarias.get(nome_tabela)
            
            if chave_primaria:
                print(f"🔄 Executando UPSERT para {nome_tabela} com chave: {chave_primaria}")
                
                # Obter colunas da tabela temporária
                colunas_temp = [row[0] for row in conexao_dw.get_records(f"""
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_name='{tabela_temp}'
                    ORDER BY ordinal_position
                """)]
                
                # Preparar INSERT com valores apropriados para todas as colunas da tabela destino
                valores_insert = []
                for col in colunas:
                    if col in colunas_temp:
                        valores_insert.append(f"temp.{col}")
                    elif col == 'created_at':
                        valores_insert.append("NOW()")
                    elif col == 'updated_at':
                        valores_insert.append("NOW()")
                    else:
                        valores_insert.append("NULL")
                
                # Preparar UPDATE apenas com colunas que existem na temp (excluindo PK)
                colunas_update_disponiveis = [col for col in colunas_temp if col != chave_primaria]
                clausula_update_base = ", ".join([f"{col}=EXCLUDED.{col}" for col in colunas_update_disponiveis])
                
                # Adicionar updated_at se existe na tabela destino
                if 'updated_at' in colunas:
                    clausula_update = clausula_update_base + ", updated_at=NOW()" if clausula_update_base else "updated_at=NOW()"
                else:
                    clausula_update = clausula_update_base
                
                sql_upsert = f"""
                    INSERT INTO dw.{nome_tabela} ({', '.join(colunas)})
                    SELECT {', '.join(valores_insert)} FROM {tabela_temp} temp
                    ON CONFLICT ({chave_primaria}) 
                    DO UPDATE SET {clausula_update}
                """
                conexao_dw.run(sql_upsert)
            else:
                print(f"🔄 Executando REPLACE completo para {nome_tabela}")
                # Replace completo para tabelas sem chave primária definida
                conexao_dw.run(f"TRUNCATE dw.{nome_tabela}")
                conexao_dw.run(f"INSERT INTO dw.{nome_tabela} SELECT * FROM {tabela_temp}")
            
            # Remove tabela temporária
            conexao_dw.run(f"DROP TABLE IF EXISTS {tabela_temp}")
            print(f"✅ Tabela {nome_tabela} carregada com sucesso")
    
    # Processa arquivo de transações CSV
    arquivo_transacoes = diretorio_base / "csv" / "transacoes.csv"
    if arquivo_transacoes.exists():
        print("🔄 Processando arquivo de transações...")
        
        colunas = _obter_colunas_tabela(conexao_dw, "transacoes")
        tabela_temp = _criar_tabela_temporaria(conexao_dw, "transacoes", str(arquivo_transacoes))
        
        # UPSERT baseado no cod_transacao
        colunas_temp = [row[0] for row in conexao_dw.get_records(f"""
            SELECT column_name
            FROM information_schema.columns
            WHERE table_name='{tabela_temp}'
            ORDER BY ordinal_position
        """)]
        
        # Preparar INSERT com valores apropriados para todas as colunas da tabela destino
        valores_insert = []
        for col in colunas:
            if col in colunas_temp:
                valores_insert.append(f"temp.{col}")
            elif col == 'created_at':
                valores_insert.append("NOW()")
            elif col == 'updated_at':
                valores_insert.append("NOW()")
            else:
                valores_insert.append("NULL")
        
        # Preparar UPDATE apenas com colunas que existem na temp (excluindo PK)
        colunas_update_disponiveis = [col for col in colunas_temp if col != "cod_transacao"]
        clausula_update_base = ", ".join([f"{col}=EXCLUDED.{col}" for col in colunas_update_disponiveis])
        
        # Adicionar updated_at se existe na tabela destino
        if 'updated_at' in colunas:
            clausula_update = clausula_update_base + ", updated_at=NOW()" if clausula_update_base else "updated_at=NOW()"
        else:
            clausula_update = clausula_update_base
        
        sql_upsert = f"""
            INSERT INTO dw.transacoes ({', '.join(colunas)})
            SELECT {', '.join(valores_insert)} FROM {tabela_temp} temp
            ON CONFLICT (cod_transacao) 
            DO UPDATE SET {clausula_update}
        """
        conexao_dw.run(sql_upsert)
        conexao_dw.run(f"DROP TABLE IF EXISTS {tabela_temp}")
        print("✅ Transações carregadas com sucesso")
    
    print("🎉 Carregamento no DW finalizado com sucesso!")

# Definição da DAG
with DAG(
    dag_id="pipeline_banvic_etl",
    default_args=argumentos_padrao,
    description="Pipeline ETL para extração e carregamento de dados do BanVic",
    start_date=datetime(2025, 1, 1),
    schedule_interval="35 4 * * *",  # Executa diariamente às 04:35
    catchup=False,  # Não executa datas passadas
    max_active_runs=1,  # Apenas uma execução por vez
    tags=["banvic", "etl", "data-warehouse"]
) as dag:
    
    # Tarefa 1: Garantir que o schema do DW existe
    tarefa_schema = PythonOperator(
        task_id="garantir_schema_dw",
        python_callable=garantir_schema_dw,
        doc_md="Cria o schema e tabelas necessárias no Data Warehouse"
    )
    
    # Tarefa 2: Extrair dados das tabelas SQL (em paralelo)
    tarefa_extracao_sql = PythonOperator(
        task_id="extrair_dados_sql",
        python_callable=extrair_dados_sql,
        doc_md="Extrai todas as tabelas do banco fonte para arquivos CSV"
    )
    
    # Tarefa 3: Extrair arquivo CSV de transações (em paralelo)
    tarefa_extracao_csv = PythonOperator(
        task_id="extrair_dados_csv",
        python_callable=extrair_dados_csv,
        doc_md="Copia o arquivo de transações CSV para o diretório de processamento"
    )
    
    # Tarefa 4: Carregar dados no DW (apenas após ambas extrações)
    tarefa_carregamento = PythonOperator(
        task_id="carregar_no_dw",
        python_callable=carregar_no_dw,
        trigger_rule="all_success",  # Só executa se ambas extrações tiverem sucesso
        doc_md="Carrega todos os dados extraídos no Data Warehouse com operações idempotentes"
    )
    
    # Definição das dependências:
    # Schema primeiro, depois extrações em paralelo, depois carregamento
    chain(tarefa_schema, [tarefa_extracao_sql, tarefa_extracao_csv], tarefa_carregamento)
