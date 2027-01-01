from __future__ import annotations

import io
import os

import polars as pl
from azure.identity import DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient


class AzureADLSManager:
    
    """Gerencia leitura e escrita de arquivos Parquet em memória no ADLS Gen2."""

    def __init__(
        self,
        account_name: str | None = None,
        file_system_name: str | None = None,
        connection_string: str | None = None,
    ) -> None:
        self.account_name = account_name or os.getenv("AZURE_STORAGE_ACCOUNT")
        self.file_system_name = file_system_name or os.getenv("AZURE_ADLS_CONTAINER")
        conn_str = connection_string or os.getenv("AZURE_STORAGE_CONNECTION_STRING")

        self._connect(conn_str)

    def _connect(self, conn_str: str | None) -> None:
 
        if conn_str:
            self.service_client = DataLakeServiceClient.from_connection_string(conn_str)
        else:
            account_url = f"https://{self.account_name}.dfs.core.windows.net"
            credential = DefaultAzureCredential()
            self.service_client = DataLakeServiceClient(account_url, credential=credential)

        self.fs_client = self.service_client.get_file_system_client(self.file_system_name)

    def upload_parquet(self, df: pl.DataFrame, path: str) -> None:
        buffer = io.BytesIO()
        df.write_parquet(buffer)
        buffer.seek(0)

        file_client = self.fs_client.get_file_client(path)
        file_client.upload_data(buffer.getvalue(), overwrite=True)

    def read_parquet(self, path: str) -> pl.DataFrame:
        file_client = self.fs_client.get_file_client(path)
        download = file_client.download_file()
        data = download.readall()
        return pl.read_parquet(io.BytesIO(data))