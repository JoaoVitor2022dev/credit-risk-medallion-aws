
# Credit Risk & Delinquency Data Pipeline (Azure Medallion)

![Microsoft Azure](https://wallpaperbat.com/img/1871941-microsoft-azure-for-small-business-benefits.jpg)

## O problema

O departamento de Risco e Crédito dependia de planilhas manuais e extrações demoradas de diferentes sistemas para acompanhar inadimplência e contratos em atraso.

Isso gerava inconsistências, retrabalho e atrasos na tomada de decisão.

## A solução

Desenvolvi um pipeline de Engenharia de Dados para automatizar a ingestão e o armazenamento dessas informações no Azure Data Lake Gen2.

O pipeline integra dados do Banco Central (SGS) e dados sintéticos de clientes e contratos CDC, utilizando Apache Parquet para armazenamento.

##  Arquitetura

```text
Banco Central SGS     Faker CDC
       |                  |
       +--------+---------+
                |
          Python + Polars
                |
           ETL Pipeline
                |
          Apache Parquet
                |
          Azure ADLS Gen2
                |
              Bronze
                |
          Silver / Gold
            (Evolução)
                |
           BI e Analytics
```

## Tecnologias

- Python
- Polars (LazyFrame e Streaming)
- Azure Data Lake Storage Gen2
- Apache Parquet
- Faker
- Banco Central SGS

## Azure Services & Resources Used

- **Azure Data Lake Storage Gen2 (ADLS Gen2):** armazenamento dos arquivos Parquet no Data Lake.
- **Azure Storage Account:** conta de armazenamento utilizada pelo projeto.
- **Access Keys / Connection String:** autenticação e conexão com o Storage.
- **Azure IAM (RBAC):** gerenciamento de identidade e permissões de acesso, caso configurado.
- **Azure Cost Management:** acompanhamento e monitoramento de custos, caso configurado.

## Estrutura

- `src/core`: estrutura base do ETL.
- `src/ingestion`: ingestão das fontes de dados.
- `src/utils`: integração com Azure.
- `.env`: variáveis de ambiente.
- `requirements.txt`: dependências.

## Resultado

Automatização da ingestão de dados, histórico organizado e uma base escalável para análises de inadimplência, NPL e Vintage, apoiando a tomada de decisão em Risco e Crédito.
