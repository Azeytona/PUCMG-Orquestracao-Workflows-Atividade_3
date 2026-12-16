# Calango Agro: pipeline de monitoramento climático

Pipeline de coleta e indenização do seguro paramétrico Calango Agro, orquestrado com Prefect 3.7.6 em Docker.

## Requisitos

- Docker Desktop (Windows/macOS) ou Docker Engine (Linux), com acesso ao socket `/var/run/docker.sock`.
- Não é necessário Python no host para executar o projeto. Todos os comandos rodam em containers.
- Opcional, para testes locais: Python 3.12 com `requirements-dev.txt`, em um ambiente virtual.

## Estrutura do projeto

```
.
├── app/
│   ├── clima.py          # clientes Open-Meteo e OpenWeatherMap
│   ├── coleta.py         # pipeline 1 (coleta-clima-diaria)
│   ├── config.py         # configurações e fuso
│   ├── db.py             # banco de auditoria
│   ├── indenizacao.py    # pipeline 2 (indenizacao-diaria)
│   └── regras.py         # regras de negócio puras
├── data/
│   └── carteira.csv      # carteira de apólices (versionada)
├── tests/
│   └── test_regras.py    # testes de fronteira
├── criar_secrets.py      # cadastro dos secrets
├── deploy.py             # work pool, limite, deployments e Automation
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── requirements-dev.txt
```

### 1. Preparar o ambiente

1. Copie `.env.example` para `.env` e defina as duas senhas indicadas no arquivo. O `.env` não deve ser versionado.
2. Confirme que a carteira está no repositório:

   ```
   git ls-files data/carteira.csv
   ```

   A saída deve mostrar `data/carteira.csv`. Se não mostrar, execute `git add -f data/carteira.csv`.

### 2. Construir as imagens

```
docker compose build
```

A imagem `calango-agro-flows:latest` contém o código, o `deploy.py`, o `criar_secrets.py` e a carteira. Qualquer alteração nesses arquivos exige novo build.

### 3. Subir a infraestrutura

```
docker compose up -d prefect-db pipeline-db server
docker compose ps
```

Só avance quando `prefect-db`, `pipeline-db` e `server` estiverem `healthy`.

### 4. Cadastrar os secrets

```
docker compose --profile deploy run --rm --entrypoint python deployer criar_secrets.py
```

Quando o script pedir `PIPELINE_DATABASE_URL`, informe a URL com a senha definida no `.env`:

```text
postgresql+psycopg2://calango:SENHA@pipeline-db:5432/calango
```

Confirme o valor sem exibir a senha. A saída deve ser `True`:

docker compose --profile deploy run --rm --entrypoint python deployer -c "from prefect.blocks.system import Secret; v=Secret.load('pipeline-db-url').get(); print(v.startswith('postgresql'))"
```

Se a saída for `False`, não continue. Execute o `criar_secrets.py` novamente.

### 5. Registrar o work pool, o limite, os deployments e a Automation

```
docker compose --profile deploy run --rm deployer
```

Este comando:

- cria o work pool `calango-docker`, se ele não existir, e configura `image_pull_policy` como `IfNotPresent`;
- cria ou corrige o limite de concorrência `api-clima` (10 execuções simultâneas);
- registra os deployments `coleta-clima-diaria` e `indenizacao-diaria`;
- cria a Automation `indenizacao-apos-coleta-ok`.

Saída esperada: `Deployments e Automation criados.`

### 6. Subir os workers

```
docker compose up -d worker
docker compose logs worker --tail 20
```

Aguarde as linhas `Discovered type 'docker'` e `Worker ... started`. Os workers sobem depois do passo 5, para encontrar o work pool e os deployments na primeira leitura.

### 7. Validar

1. Em `http://localhost:4200`, confira:
   - **Work Pools:** `calango-docker` com worker **Online**;
   - **Deployments:** `coleta-clima-diaria` com cron `0 6 * * *` e timezone `America/Sao_Paulo`; `indenizacao-diaria` sem agenda;
   - **Automations:** `indenizacao-apos-coleta-ok` ativa;
   - **Concurrency Limits:** `api-clima` com limite 10.
2. Em **Deployments**, abra `coleta-clima-diaria` e clique em **Run > Quick run**.
3. Acompanhe a execução:

   ```
   docker compose logs worker --tail 50
   ```

   A saída esperada tem `submitting flow run` e logs de `capturar-municipio`, sem `ValidationError`, `ImageNotFound` ou `Could not parse SQLAlchemy URL`.
4. Ao concluir com sucesso, `indenizacao-diaria` é disparada pela Automation.

### Após alterações no código

```
docker compose build
docker compose up -d worker
docker compose --profile deploy run --rm deployer
```

A ordem importa: o build atualiza a imagem, o `up` recria os workers com ela, e o `deployer` atualiza os deployments.

## Testes

Execute em um ambiente virtual local, com Python 3.12:

```
pip install -r requirements-dev.txt
python -m pytest tests/
```

Os testes cobrem as fronteiras das regras de negócio: limite, 120% do limite, previsão de 5 mm, divergência de 3 °C e valor em centavos. O `requirements-dev.txt` deve incluir `pytest`.

## Arquitetura

- **Servidor Prefect** (Postgres próprio): orquestra, agenda e registra execuções.
- **Pipeline 1 (`coleta-clima-diaria`)**: cron diário às 06:00, em `America/Sao_Paulo`. Consulta cada município uma vez, em paralelo, nas duas fontes, com retries para falhas transitórias. Grava por data no banco de auditoria.
- **Automation**: quando a coleta conclui com sucesso, dispara o pipeline 2.
- **Pipeline 2 (`indenizacao-diaria`)**: sem agenda. Confere se a coleta da data teve sucesso, calcula as decisões e grava por data.
- **Banco de auditoria (`pipeline-db`)**: tabelas `execucao_coleta`, `coleta_municipio` e `decisao_apolice`, acessíveis a todos os workers.
- **Workers Docker**: executam os flows em containers a partir da imagem `calango-agro-flows:latest`, construída localmente.
- **Handoff entre pipelines**: apenas a data de referência, gravada em uma Variable do Prefect após sucesso.

## Decisões por problema

**1. Não termina a tempo (consultas em série).**
Decisão: captura paralela com `.submit()` do Prefect, uma task por município, com limite de concorrência por tag (`api-clima`).
Motivo: o tempo passa a depender do maior município, não da soma de todos. O limite protege as APIs de rate limit.

**2. Um erro para tudo.**
Decisão: cada município é uma task independente, com 3 retries para falhas transitórias. Erros de formato ou série não são repetidos, porque uma nova tentativa não os corrige. Falha em um município é registrada e a coleta continua. Só se mais de 20% falharem, a coleta termina com falha.
Motivo: separa problema pontual de problema sistêmico, como API fora do ar ou chave inválida.

**3. Dados perdidos (máquina desligada).**
Decisão: a execução roda em workers Docker agendados pelo servidor, não em um notebook. Os resultados ficam em Postgres.
Motivo: não depende de uma máquina específica. Com dois workers, a falha de um não para a coleta.

**4. Pagamento indevido (estação com defeito).**
Decisão: cada município é consultado em duas fontes independentes. Divergência de temperatura acima de 3 °C marca o município como suspeito. Suspeitos e falhas não geram indenização nem alerta e vão para conferência manual.
Motivo: um sensor com defeito tende a divergir da outra fonte. Nada é pago automaticamente sem conferência nesses casos.

**5. Sem prova (contestação do produtor).**
Decisão: o resultado de cada dia é gravado por data de referência, com a coleta por município e a decisão por apólice. Reexecuções substituem somente o dia reprocessado.
Motivo: permite reconstruir quais dados fundamentaram cada decisão.

**6. Chave exposta.**
Decisão: a API key do OpenWeatherMap fica em Secret Block (`openweathermap-api-key`) e é lida em tempo de execução. A URL do banco fica em Secret Block (`pipeline-db-url`), lida no código com `Secret.load`. Ela não passa por variável de ambiente nem por template. Erros de HTTP são convertidos em mensagens sem URL, e as exceções são suprimidas para não expor a chave.
Motivo: nenhuma credencial aparece no código, no repositório ou nos logs.

**7. Pipeline de indenização só após sucesso.**
Decisão: Automation com gatilho em `prefect.flow-run.Completed` da coleta, mais uma checagem no banco de que o status é `sucesso`.
Motivo: dupla proteção. Uma coleta com falha nunca dispara a indenização.

**8. Valores monetários e limites.**
Decisão: `Decimal` para valor segurado, fator e milímetros, com arredondamento ROUND_HALF_UP em centavos.
Motivo: evita erros de ponto flutuante nas fronteiras (limite exato e faixa de 20%).

**9. Municípios homônimos.**
Decisão: a deduplicação usa o par (município, UF).
Motivo: dois municípios com o mesmo nome em estados diferentes são consultados separadamente, com suas próprias coordenadas.

## Notas de implementação (Prefect 3.7.6)

- `requirements.txt` usa `prefect[docker]==3.7.6`. Sem o extra, o worker do tipo `docker` não inicia.
- A agenda usa `CronSchedule(cron="0 6 * * *", timezone="America/Sao_Paulo")` dentro de `schedules=[...]`. O método `deploy()` não aceita `timezone` diretamente.
- A Automation é criada com `AutomationCore`, porque `Automation` exige um `id` gerado pelo servidor.
- O `deploy.py` cria o work pool, define `image_pull_policy` como `IfNotPresent` no base job template e garante o limite `api-clima`. O valor `IF_NOT_PRESENT` não é aceito pelo Prefect.
- Os job variables dos deployments contêm somente `networks`. A imagem é local e não existe em registry, por isso o pull é feito como `IfNotPresent`.
- O `.dockerignore` impede que `.venv`, `.git`, `.env` e caches entrem no build.
- O `.gitignore` inclui `.venv/` e `.env`.
- O `docker-compose.yml` espera o `server` ficar `healthy` antes de subir o `worker` e de executar o `deployer`.

## Segurança

- Nenhum segredo no código, no repositório ou nos logs.
- Porta do servidor Prefect restrita ao localhost.
- O socket do Docker dá privilégio de root no host. Em produção, use um worker Kubernetes ou um host Docker remoto dedicado.
- Limite de concorrência das APIs por tag.

## Solução de problemas

| Sintoma | Causa | Correção |
|---|---|---|
| `can't open file '/opt/calango/criar_secrets.py'` | A imagem foi construída antes da inclusão do arquivo | Executar `docker compose build` e repetir o passo 4 |
| `KeyError: 'variables'` no `deploy.py` | O template do work pool está vazio ou incompleto | Coberto por `_garantir_work_pool`, que usa o template padrão do `prefect-docker` |
| `ValidationError` em `image_pull_policy` | O valor `IF_NOT_PRESENT` não é aceito | Usar `IfNotPresent`, já definido no `deploy.py`, e executar o passo 5 |
| `Unable to start worker` | Falta o pacote `prefect-docker` | Usar `prefect[docker]==3.7.6` e executar `docker compose build` |
| `ImageNotFound` / `pull access denied` | O worker tenta baixar a imagem local | Coberto pelo `IfNotPresent`. Se persistir, execute o passo 5 novamente |
| `Could not parse SQLAlchemy URL` com hexadecimal de 32 caracteres | O secret `pipeline-db-url` foi gravado com um ID de bloco | Repetir o passo 4 e confirmar que a saída é `True` |
| `Aborted submission ... PENDING state` | Dois workers disputam a mesma run | Comportamento normal; o segundo desiste |
| Run em `Pending` sem sair disso | Nenhum worker online no pool | Ver `docker compose logs worker` e o status em Work Pools |
| Worker não encontra o work pool | O worker subiu antes do passo 5 | Executar `docker compose restart worker` |
| Coleta em `Failed` com `Coleta abortada` | Mais de 20% dos municípios falharam | Ver o log `Município com falha` para identificar a causa comum (API ou chave) |

## Limitações conhecidas e próximos passos

- Uma leitura de 0 mm que coincide nas duas fontes não é detectada pela regra de temperatura. Recomenda-se uma regra adicional de sanidade pluviométrica, por exemplo comparando com a média histórica do município.
- Todos os workers estão no mesmo host. Para escalar entre máquinas, use um worker Kubernetes.

