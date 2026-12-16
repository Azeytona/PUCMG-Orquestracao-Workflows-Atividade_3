"""Cadastra os segredos no Prefect como Secret Blocks.

Resumo: pede a API key do OpenWeatherMap e a URL do banco de auditoria sem
exibi-las (getpass) e as salva como Secret Blocks. Nada vai para o repositório.
Execute uma vez por ambiente com PREFECT_API_URL apontando para o servidor.
"""
import getpass

from prefect.blocks.system import Secret


def main() -> None:
    api_key = getpass.getpass("API key do OpenWeatherMap: ")
    Secret(value=api_key).save("openweathermap-api-key", overwrite=True)

    db_url = getpass.getpass("PIPELINE_DATABASE_URL (ex.: postgresql+psycopg2://calango:SENHA@pipeline-db:5432/calango): ")
    Secret(value=db_url).save("pipeline-db-url", overwrite=True)

    print("Secret Blocks salvos: openweathermap-api-key, pipeline-db-url.")


if __name__ == "__main__":
    main()