# Credit Risk & Delinquency Data Pipeline (AWS Medallion)

Sistema automatizado para acompanhar a saude carteira de credito, identificar clientes com 

atraso credito (acima de 90 dias) e medir a evolucao da inadimplencia por safra, 

eliminando controles manuais e dando visibilidade  para a tomada de decisao financeira.

## Arquitetura do Projeto

```text
[API BCB SGS] --+
                +--? [Amazon S3 - Bronze (Parquet)] --? [Silver] --? [Gold (NPL, Aging, Vintage)] --? [Amazon Athena]
[Faker CDC]  ---+