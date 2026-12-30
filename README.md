# Credit Risk & Delinquency Data Pipeline (Azure Medallion)

![Microsoft Azure](https://wallpaperbat.com/img/1871941-microsoft-azure-for-small-business-benefits.jpg)

Sistema automatizado para acompanhar a saúde da carteira de crédito, identificar clientes com atraso crítico (acima de 90 dias) e medir a evolução da inadimplência por safra, eliminando controles manuais e dando visibilidade para a tomada de decisão financeira.

## Arquitetura do Projeto

```text
[API BCB SGS] --+
                +--> [Azure ADLS Gen2 - Bronze (Parquet)] --> [Silver] --> [Gold (NPL, Aging, Vintage)] --> [Consultas / BI]
[Faker CDC]  ---+