# multimodal-stream

This project explores streaming multimodal data and various concepts around it.

author: @swagatip **Author:** [@swagatip](https://github.com/swagatip)  
**AI assistant:** GitHub Copilot

## Demos

### Demo 1: Kafka text-message round trip

This demo sends a text message through Kafka using the project producer and consumer, then verifies the consumer received it. The script creates and deletes a unique topic for each run.

Complete the local setup below first. From the repository root, run:

```powershell
$env:PYTHONPATH = ".\src"
python .\demos\demo1_text_message\run_demo.py
```

Expected output:

![Demo 1 output showing a Kafka text message sent and received](./demos/demo1_text_message/demo1_text_message_result.png)

### Demo 2: Kafka video-message round trip

This demo chunks `autumn_leaves.mp4`, sends the chunks and completion event through Kafka, and uses the consumer to stitch and verify the video. It logs periodic producer and consumer progress, then writes the received file beside the source as `autumn_leaves_received.mp4`. The script creates and deletes a unique Kafka topic and removes its temporary object-storage data after a successful send.

With Kafka and SeaweedFS running and the environment variables from the local setup configured, run from the repository root:

```powershell
$env:PYTHONPATH = ".\src"
python .\demos\demo2_video_message\run_demo.py
```

Demo:

https://github.com/user-attachments/assets/765b9d62-d834-43e3-a486-e64aea3f6d9f


## Configurations

### Configuration to setup Kafka producer-consumer locally

Prerequisites: Docker Desktop and Python 3.10 or later.

1. Configure local SeaweedFS S3 credentials, and Postgres database password. Start Kafka, SeaweedFS, and Postgres from the repository root. Use local-only credentials, and keep these environment variables set in the PowerShell session where you run the application:

```powershell
$env:AWS_ACCESS_KEY_ID = "local-video-access-key"
$env:AWS_SECRET_ACCESS_KEY = "local-video-secret-key-change-me"
$env:AWS_DEFAULT_REGION = "us-east-1"
$env:OBJECT_STORAGE_ENDPOINT_URL = "http://localhost:8333"
$env:POSTGRES_PASSWORD = "choose-a-local-development-password"
docker compose up -d
```
Tip: Run the following to see if docker is running:

```powershell
 docker compose ps
 ```

2. Create a Python virtual environment and install the client dependency:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

3. Initialize the topic before starting the producer or consumer. This script waits for Kafka to become ready and is safe to run more than once:

```powershell
python .\scripts\initialize_kafka_topic.py
```

The script defaults to `localhost:9092`, one partition, and a replication factor of one for the local single-broker setup. Configure appropriate broker access and topic settings before using it with a production cluster.

4. Start the consumer in one terminal. With `auto.offset.reset` set to `earliest`, a consumer group with no committed offsets starts at the earliest retained message, so it may receive messages published before it subscribed.

```powershell
python .\src\multimodal_stream\consumer.py
```

5. In a second terminal, start the producer:

```powershell
python .\src\multimodal_stream\producer.py
```

6. Verify that the consumer prints the text message sent by the producer.

7. Stop the consumer with Ctrl+C. Stop Kafka when finished:

```powershell
docker compose down
```
### Configuration to setup postgresql database locally

PostgreSQL is available locally at `localhost:5432`. Compose creates the `multimodal_stream` database and a `sample_table` with a text primary key (`id`) and a required text `value` column. Its data is kept in the `postgres_data` named volume.

The SQL initialization script runs automatically when PostgreSQL first creates its data directory. If you already have a database volume, apply it manually to create `sample_table`:

```powershell
docker compose exec -T postgres psql -U multimodal_stream -d multimodal_stream -f /docker-entrypoint-initdb.d/001_init_postgres.sql
```

1. Steps to verify SQL Connection:
```powershell
$env:AWS_ACCESS_KEY_ID = "local-video-access-key"
$env:AWS_SECRET_ACCESS_KEY = "local-video-secret-key-change-me"
$env:AWS_DEFAULT_REGION = "us-east-1"
$env:POSTGRES_PASSWORD = "choose-a-local-development-password"
docker compose up -d postgres
docker compose ps postgres
```

2. Verify if postgres is accepting connections:
```powershell
docker compose exec postgres pg_isready -U multimodal_stream -d multimodal_stream
```
Output should look like this:

```powershell
/run/postgresql:5432 - accepting connections
```

3. Verify a basic query succeeds: 
```powershell
 docker compose exec postgres psql -U multimodal_stream -d multimodal_stream -c "SELECT 1;"
 ```

```powershell
?column? 
----------
        1
(1 row)
```

4. Check the table and try a row:

```powershell
docker compose exec postgres psql -U multimodal_stream -d multimodal_stream -c "\d sample_table"
docker compose exec postgres psql -U multimodal_stream -d multimodal_stream -c "INSERT INTO sample_table (id, value) VALUES ('demo-1', 'hello PostgreSQL') ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value"
docker compose exec postgres psql -U multimodal_stream -d multimodal_stream -c "SELECT id, value FROM sample_table"
```

5. List tables in the database

```powershell
docker compose exec postgres psql -U multimodal_stream -d multimodal_stream -c "\dt"
```

#### Python repository for `sample_table`

The repository provides `create`, `get`, `list_all`, `update`, and `delete` methods. Set the connection URL in the same PowerShell session after choosing a local password:

```powershell
$env:DATABASE_URL = "postgresql+psycopg://multimodal_stream:$($env:POSTGRES_PASSWORD)@localhost:5432/multimodal_stream"
```

Run the script from the repository root to exercise all five operations against PostgreSQL. It creates a uniquely named temporary record and deletes it when finished:

```powershell
$env:PYTHONPATH = ".\src"
$env:DATABASE_URL = "postgresql+psycopg://multimodal_stream:$($env:POSTGRES_PASSWORD)@localhost:5432/multimodal_stream"
python .\scripts\database\sample_postgres_repository.py
```
Output should look like this:

```powershell
Created record: SampleTableRecord(id='sample-check-2c0c01b6', value='initial value')
Read record: SampleTableRecord(id='sample-check-2c0c01b6', value='initial value')
Updated record: SampleTableRecord(id='sample-check-2c0c01b6', value='updated value')
Listed records successfully.
Deleted record: sample-check-2c0c01b6
PostgreSQL repository CRUD check passed.
```


Run the repository unit tests with SQLite in memory:

```powershell
$env:PYTHONPATH = ".\src"
python -m unittest discover -s tests\unit\database -v
```

### Day-to-Day Development Workflow

After completing the initial configuration, run these commands from the repository root in PowerShell. Keep the environment variables from the setup section set in the same PowerShell session; set them again if you open a new session.

1. Set up the environment variables: 
```powershell
$env:AWS_ACCESS_KEY_ID = "local-video-access-key"
$env:AWS_SECRET_ACCESS_KEY = "local-video-secret-key-change-me"
$env:AWS_DEFAULT_REGION = "us-east-1"
$env:OBJECT_STORAGE_ENDPOINT_URL = "http://localhost:8333"
$env:POSTGRES_PASSWORD = "choose-a-local-development-password"
$env:PYTHONPATH = ".\src"
```

1. Start Kafka, SeaweedFS and Postgres if needed:

   ```powershell
   docker compose ps # To check the docker status
   docker compose down # Shutdown the docker if you need a restart
   docker compose up -d #Start the docker, if it is not running already
   ```

2. Set the source path and run the unit/integration tests:

   ```powershell
   python -m unittest discover -s tests\unit -v
   python -m unittest discover -s tests\integration -v
   ```

### Local video object storage with SeaweedFS

SeaweedFS exposes an S3-compatible API for local development. The Compose service stores data in a named volume, so uploaded objects remain after `docker compose down`.

1. Start the SeaweedFS service using the Compose command above. Its S3 API endpoint is `http://localhost:8333`
Note: the link is not a browser console. Use an S3 client configured with the credentials above to access it. Opening the endpoint in a browser sends an unauthenticated request and may return `AccessDenied`.
2. Install project dependencies and set the source path if not already done:

   ```powershell
   python -m pip install -r requirements.txt
   $env:PYTHONPATH = ".\src"
   ```

3. Run the integration test. It creates the `video-chunks` bucket if needed, chunks a sample file, uploads and downloads each chunk, verifies the reconstructed bytes, and removes the test objects:

   ```powershell
   python -m unittest discover -s tests\integration -p test_video_object_storage.py -v
   ```

   To list buckets and confirm `video-chunks` and `video-assembled` exist:

   ```powershell
   python -c "import boto3, os; s3=boto3.client('s3', endpoint_url=os.environ['OBJECT_STORAGE_ENDPOINT_URL'], region_name='us-east-1'); print([bucket['Name'] for bucket in s3.list_buckets()['Buckets']])"
   ```

`S3ObjectStorage` uses `OBJECT_STORAGE_ENDPOINT_URL` for SeaweedFS and the standard AWS credential/region environment variables. For AWS S3, leave the endpoint unset and use an IAM role or appropriately scoped credentials. The Compose credentials are for local development only.

`VideoProducer` composes the chunker, object storage, and Kafka producer. It uploads each chunk to `VIDEO_CHUNKS_BUCKET`. 
`VideoConsumer` stitches the chunks and stores stitched video to `VIDEO_ASSEMBLED_BUCKET`.

### Tests

- Unit tests use mocks and do not require external services.
- Kafka integration tests require the local broker and create/use a separate `messages.integration` topic.
- The video object-storage integration test requires SeaweedFS and its S3 credentials. It creates the `video-chunks` bucket if needed, so the credentials must be allowed to create or access that bucket.
- The video producer-consumer integration test requires Kafka and SeaweedFS. It covers interleaved videos, invalid metadata, incomplete event sequences, duplicate events, and missing or corrupt source chunks in addition to the successful round trip. Each test uses a unique Kafka topic and removes its test objects and topic afterward. It uses the bucket names configured in `src/multimodal_stream/config.py` (`video-chunks` and `video-assembled`); the credentials must be allowed to create or access both buckets and delete the test objects.

Run the unit and integration test suites separately:

```powershell
$env:PYTHONPATH = ".\src"
python -m unittest discover -s tests\unit -v
python -m unittest discover -s tests\integration -v
```

If you want to turn on warnings in your tests:
```powershell
$env:PYTHONPATH = ".\src"
python -W default -m unittest discover -s tests\unit -v
python -W default -m unittest discover -s tests\integration -v
```

Integration testing individual files and test cases:

```powershell
$env:PYTHONPATH = ".\src"
python -m unittest discover -s tests\integration -p test_file.py -v
python -m unittest discover -s tests\integration -p test_file.py -k test_case_name -v
```

Run the video producer-consumer integration test separately:

```powershell
$env:PYTHONPATH = ".\src"
python -m unittest discover -s tests\integration -p test_video_producer_consumer.py -v
```


Unit testing individual files and test cases:

```powershell
$env:PYTHONPATH = ".\src"
python -m unittest discover -s tests\unit -p test_file.py -v
python -m unittest discover -s tests\unit -p test_file.py -k test_case_name -v
```

The consumer CLI configures INFO logging so video event metadata appears in the console. Unit tests that load the test-only logging configuration from `tests\unit\logging.ini` also display `INFO` messages from the `multimodal_stream` package. Applications embedding package components should configure logging in their own entry point.

### Optional Kafka CLI smoke test

These commands run Kafka's bundled command-line tools inside the `kafka` container. Run them from the repository root while the broker is running.

1. Create the topic if it does not exist:

   ```powershell
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic messages --partitions 1 --replication-factor 1
   ```

2. List the topics to verify `messages` exists:

   ```powershell
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
   ```

3. In one terminal, start a console consumer:

   ```powershell
   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic messages --from-beginning
   ```

4. In a second terminal, start a console producer:

   ```powershell
   docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic messages
   ```

   Type a message and press Enter. It should appear in the consumer terminal. The `--from-beginning` option also displays messages already in the topic. Press Ctrl+C in each terminal to stop the CLI tools.
