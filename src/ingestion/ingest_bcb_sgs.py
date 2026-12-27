import argparse
import logging
from datetime import datetime

import polars as pl
import requests

from src.core.etl_job import ETLJob

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

class BcbSgsIngestionJob(ETLJob):
    
    """Ingestao de series macroeconomicas do Banco Central (SGS) -> S3 Bronze."""

    SERIES_BCB = {
        "inadimplencia_total": 21082,
        "taxa_media_juros": 20714,
    }

    def __init__(self, dt_ref: str, data_inicial: str = "01/01/2023") -> None:
        super().__init__(dt_ref=dt_ref)
        self.data_inicial = data_inicial

    def extract(self) -> dict[str, list[dict]]:
        
        """Busca os dados brutos (JSON) na API do Banco Central."""
        
        payloads: dict[str, list[dict]] = {}
        
        for nome, codigo in self.SERIES_BCB.items():
        
            url = (
                f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
                f"?formato=json&dataInicial={self.data_inicial}"
            )
        
            logger.info("Consultando API BCB | Serie: %s (%d)", nome, codigo)
        
            response = requests.get(url, timeout=30)
        
            response.raise_for_status()
        
            payloads[nome] = response.json()
        
        return payloads

    def transform(self, data: dict[str, list[dict]]) -> pl.DataFrame:
        
        """Converte os JSONs para Polars, ajusta tipos e concatena as series."""
        
        dfs = []

        for nome, dados in data.items():
        
            codigo = self.SERIES_BCB[nome]
        
            df = (
                pl.DataFrame(dados)
                .with_columns(
                    [
                        pl.lit(nome).alias("indicador"),
                        pl.lit(codigo).alias("codigo_serie"),
                        pl.col("valor").cast(pl.Float64),
                        pl.col("data")
                        .str.strptime(pl.Date, "%d/%m/%Y")
                        .alias("data_referencia"),
                    ]
                )
                .select(["data_referencia", "indicador", "codigo_serie", "valor"])
            )

            dfs.append(df)

        return pl.concat(dfs).with_columns(pl.lit(self.dt_ref).alias("dt_ref"))


    def load(self, data: pl.DataFrame) -> str:
        
        """Envia o DataFrame consolidado em Parquet para a camada Bronze."""
        
        return self.s3.upload_parquet(
            df=data,
            layer="bronze",
            table="bcb_sgs",
            dt_ref=self.dt_ref,
        )


if __name__ == "__main__":
    
    parser = argparse.ArgumentParser(description="Ingestao API SGS BCB -> S3 Bronze (POO)")
    
    parser.add_argument(
        "--dt-ref",
        default=datetime.now().strftime("%Y-%m-%d"),
        help="Data de referencia no formato YYYY-MM-DD",
    )
    
    args = parser.parse_args()

    job = BcbSgsIngestionJob(dt_ref=args.dt_ref)
    
    job.run()        