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
   
    """Ingestao de series macroeconomicas do Banco Central (SGS) -> Lake Bronze."""

    SERIES_BCB = {
        "inadimplencia_total": 21082,
        "taxa_media_juros": 20714,
    }

    def __init__(self, dt_ref: str, data_inicial: str = "01/01/2023") -> None:
        super().__init__(dt_ref=dt_ref)
        self.data_inicial = data_inicial

    def extract(self) -> dict[str, pl.LazyFrame]:
    
        """Busca os dados brutos (JSON) na API do Banco Central e retorna LazyFrames."""
        
        payloads: dict[str, pl.LazyFrame] = {}

        for nome, codigo in self.SERIES_BCB.items():
         
          url = (
              f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
              f"?formato=json&dataInicial={self.data_inicial}"
          )
  
          logger.info("Consultando API BCB | Serie: %s (%d)", nome, codigo)
  
          response = requests.get(url, timeout=30)
          
          response.raise_for_status()
  
          rows = response.json()
          
          df = pl.DataFrame(rows) if rows else pl.DataFrame(schema={"data": pl.Utf8, "valor": pl.Utf8})
          
          payloads[nome] = df.lazy()

        return payloads

    def transform(self, data: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
        
        """Padroniza tipos e concatena as series do BCB em LazyFrame."""
        
        lazy_frames: list[pl.LazyFrame] = []
    
        for nome, lf in data.items():
        
            codigo = self.SERIES_BCB[nome]
        
            lf_padronizado = (
                lf.with_columns(
                    [
                        pl.lit(nome).alias("indicador"),
                        pl.lit(codigo).alias("codigo_serie"),
                        pl.col("valor").cast(pl.Float64, strict=False),
                        pl.col("data")
                        .str.strptime(pl.Date, "%d/%m/%Y", strict=False)
                        .alias("data_referencia"),
                    ]
                )
                .select(["data_referencia", "indicador", "codigo_serie", "valor"])
            )
            
            lazy_frames.append(lf_padronizado)
    
        if not lazy_frames:
            return pl.LazyFrame(
                schema={
                    "data_referencia": pl.Date,
                    "indicador": pl.Utf8,
                    "codigo_serie": pl.Int64,
                    "valor": pl.Float64,
                    "dt_ref": pl.Utf8,
                }
            )
    
        return pl.concat(lazy_frames, how="vertical_relaxed").with_columns(
            pl.lit(self.dt_ref).alias("dt_ref")
        )

    def load(self, data: pl.LazyFrame) -> str:
    
       """Materializa o LazyFrame e envia o Parquet para o container bronze."""
       
       path = f"bcb_sgs/dt_ref={self.dt_ref}/data.parquet"
       
       df = data.collect()
       
       return self.storage.upload_parquet(df, path)


if __name__ == "__main__":
    
    parser = argparse.ArgumentParser(description="Ingestao API SGS BCB -> Lake Bronze (POO)")
    
    parser.add_argument(
        "--dt-ref",
        default=datetime.now().strftime("%Y-%m-%d"),
        help="Data de referencia no formato YYYY-MM-DD",
    )
    
    args = parser.parse_args()

    job = BcbSgsIngestionJob(dt_ref=args.dt_ref)
    
    job.run()