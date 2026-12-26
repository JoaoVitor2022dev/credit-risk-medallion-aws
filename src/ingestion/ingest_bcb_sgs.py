import argparse
import logging
from datetime import datetime

import polars as pl
import requests

from src.utils.aws_s3 import S3Manager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

# Series publicas do Banco Central (SGS)
SERIES_BCB = {
    "inadimplencia_total": 21082,
    "taxa_media_juros": 20714,
}

def fetch_bcb_series(nome: str, codigo: int, data_inicial: str = "01/01/2023") -> pl.DataFrame:
   
    """Busca uma sua historia na API SGS do Banco Central."""
   
    url = (
        f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
        f"?formato=json&dataInicial={data_inicial}"
    )
   
    logger.info("Consultando API BCB | Serie: %s (%d)", nome, codigo)

    response = requests.get(url, timeout=30)
   
    response.raise_for_status()
   
    dados = response.json()

    return (
        pl.DataFrame(dados)
        .with_columns(
            [
                pl.lit(nome).alias("indicador"),
                pl.lit(codigo).alias("codigo_serie"),
                pl.col("valor").cast(pl.Float64),
                pl.col("data").str.strptime(pl.Date, "%d/%m/%Y").alias("data_referencia"),
            ]
        )
        .select(["data_referencia", "indicador", "codigo_serie", "valor"])
    )

def run(dt_ref: str) -> None:
    
    dfs = [fetch_bcb_series(nome, codigo) for nome, codigo in SERIES_BCB.items()]
    
    df_final = pl.concat(dfs).with_columns(pl.lit(dt_ref).alias("dt_ref"))

    s3 = S3Manager()
    
    uri = s3.upload_parquet(df=df_final, layer="bronze", table="bcb_sgs", dt_ref=dt_ref)
    
    logger.info("Ingestao BCB finalizada com sucesso: %s", uri)  

if __name__ == "__main__":
    
    parser = argparse.ArgumentParser(description="Ingestao API SGS do Banco Central -> S3 Bronze")
    
    parser.add_argument(
        "--dt-ref",
        default=datetime.now().strftime("%Y-%m-%d"),
        help="Data de referencia no formato YYYY-MM-DD",
    )
    
    args = parser.parse_args()
    
    run(dt_ref=args.dt_ref)      

