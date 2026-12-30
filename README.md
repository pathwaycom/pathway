<div align="center">
  <a href="https://pathway.com/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://pathway.com/logo-light.svg">
      <img src="https://pathway.com/logo-dark.svg">
    </picture>
  </a>
  <br /><br />
  <a href="https://trendshift.io/repositories/10388" target="_blank"><img src="https://trendshift.io/api/badge/repositories/10388" alt="pathwaycom%2Fpathway | Trendshift" style="width: 250px; height: 55px;" width="250" height="55"/></a>
  <br /><br />
</div>
<p align="center">
        <a href="https://github.com/pathwaycom/pathway/actions/workflows/ubuntu_test.yml">
        <img src="https://github.com/pathwaycom/pathway/actions/workflows/ubuntu_test.yml/badge.svg" alt="ubuntu"/>
        <br>
        <a href="https://github.com/pathwaycom/pathway/actions/workflows/release.yml">
        <img src="https://github.com/pathwaycom/pathway/actions/workflows/release.yml/badge.svg" alt="Last release"/></a>
        <a href="https://badge.fury.io/py/pathway"><img src="https://badge.fury.io/py/pathway.svg" alt="PyPI version" height="18"></a>
        <a href="https://badge.fury.io/py/pathway"><img src="https://static.pepy.tech/badge/pathway" alt="PyPI downloads" height="18"></a>
        <a href="https://github.com/pathwaycom/pathway/blob/main/LICENSE.txt">
        <img src="https://img.shields.io/badge/license-BSL-green" alt="License: BSL"/></a>
      <br>
        <a href="https://discord.gg/pathway">
        <img src="https://img.shields.io/discord/1042405378304004156?logo=discord"
            alt="chat on Discord"></a>
        <a href="https://twitter.com/intent/follow?screen_name=pathway_com">
        <img src="https://img.shields.io/twitter/follow/pathwaycom"
            alt="follow on Twitter"></a>
        <a href="https://linkedin.com/company/pathway">
        <img src="https://img.shields.io/badge/pathway-0077B5?style=social&logo=linkedin" alt="follow on LinkedIn"></a>
      <a href="https://github.com/dylanhogg/awesome-python/blob/main/README.md">
      <img src="https://awesome.re/badge.svg" alt="Awesome Python"></a>
      <a href="https://gurubase.io/g/pathway">
      <img src="https://img.shields.io/badge/Gurubase-Ask%20Pathway%20Guru-006BFF" alt="Pathway Guru"></a>
    <br>
    <a href="#getting-started">Getting Started</a> |
    <a href="#deployment">Deployment</a> |
    <a href="#resources">Documentation and Support</a> |
    <a href="https://pathway.com/blog/">Blog</a> |
    <a href="#contribution-guidelines">Contributing</a> |
    <a href="#license">License</a>

  
</p>

# Pathway<a id="pathway"> Live Data Framework</a>

[Pathway Live Data Framework](https://pathway.com) is a Python ETL framework for stream processing, real-time analytics, LLM pipelines, and RAG.

Pathway Live Data Framework comes with an **easy-to-use Python API**, allowing you to seamlessly integrate your favorite Python ML libraries.
Pathway Live Data Framework code is versatile and robust: **you can use it in both development and production environments, handling both batch and streaming data effectively**.
The same code can be used for local development, CI/CD tests, running batch jobs, handling stream replays, and processing data streams.

Pathway Live Data Framework is powered by a **scalable Rust engine** based on Differential Dataflow and performs incremental computation.
Your Pathway Live Data Framework code, despite being written in Python, is run by the Rust engine, enabling multithreading, multiprocessing, and distributed computations.
All the pipeline is kept in memory and can be easily deployed with **Docker and Kubernetes**.

You can install Pathway Live Data Framework with pip:
```
pip install -U pathway
```

For any questions, you will find the community and team behind the project [on Discord](https://discord.com/invite/pathway).

## Use-cases and templates

Ready to see what Pathway Live Data Framework can do?

[Try one of our easy-to-run examples](https://pathway.com/developers/templates)!

Available in both notebook and docker formats, these ready-to-launch examples can be launched in just a few clicks. Pick one and start your hands-on experience with Pathway Live Data Framework today!

### Event processing and real-time analytics pipelines
With its unified engine for batch and streaming and its full Python compatibility, Pathway Live Data Framework  makes data processing as easy as possible. It's the ideal solution for a wide range of data processing pipelines, including:

- [Showcase: Real-time ETL.](https://pathway.com/developers/templates/kafka-etl)
- [Showcase: Event-driven pipelines with alerting.](https://pathway.com/developers/templates/realtime-log-monitoring)
- [Showcase: Realtime analytics.](https://pathway.com/developers/templates/linear_regression_with_kafka)
- [Docs: Switch from batch to streaming.](https://pathway.com/developers/user-guide/connecting-to-data/switch-from-batch-to-streaming)



### AI Pipelines

Pathway Live Data Framework provides dedicated LLM tooling to build live LLM and RAG pipelines. Wrappers for most common LLM services and utilities are included, making working with LLMs and RAGs pipelines incredibly easy. Check out our [LLM xpack documentation](https://pathway.com/developers/user-guide/llm-xpack/overview).

Don't hesitate to try one of our runnable examples featuring LLM tooling.
You can find such examples [here](https://pathway.com/developers/user-guide/llm-xpack/llm-examples).

  - [Template: Unstructured data to SQL on-the-fly.](https://pathway.com/developers/templates/unstructured-to-structured)
  - [Template: Private RAG with Ollama and Mistral AI](https://pathway.com/developers/templates/private-rag-ollama-mistral)
  - [Template: Adaptive RAG](https://pathway.com/developers/templates/adaptive-rag)
  - [Template: Multimodal RAG with gpt-4o](https://pathway.com/developers/templates/multimodal-rag)

## Features

- **A wide range of connectors**: Pathway Live Data Framework comes with connectors that connect to external data sources such as Kafka, GDrive, PostgreSQL, or SharePoint. Its Airbyte connector allows you to connect to more than 300 different data sources. If the connector you want is not available, you can build your own custom connector using Pathway Live Data Framework Python connector.
- **Stateless and stateful transformations**: Pathway Live Data Framework supports stateful transformations such as joins, windowing, and sorting. It provides many transformations directly implemented in Rust. In addition to the provided transformation, you can use any Python function. You can implement your own or you can use any Python library to process your data.
- **Persistence**: Pathway Live Data Framework provides persistence to save the state of the computation. This allows you to restart your pipeline after an update or a crash. Your pipelines are in good hands with Pathway Live Data Framework !
- **Consistency**: Pathway Live Data Framework handles the time for you, making sure all your computations are consistent. In particular, Pathway Live Data Framework manages late and out-of-order points by updating its results whenever new (or late, in this case) data points come into the system. The free version of Pathway Live Data Framework  gives the "at least once" consistency while the enterprise version provides the "exactly once" consistency.
- **Scalable Rust engine**: with Pathway Live Data Framework Rust engine, you are free from the usual limits imposed by Python. You can easily do multithreading, multiprocessing, and distributed computations.
- **LLM helpers**: Pathway Live Data Framework provides an LLM extension with all the utilities to integrate LLMs with your data pipelines (LLM wrappers, parsers, embedders, splitters), including an in-memory real-time Vector Index, and integrations with LLamaIndex and LangChain. You can quickly build and deploy RAG applications with your live documents.


## Getting started<a id="getting-started"></a>

### Installation<a id="installation"></a>

Pathway Live Data Framework requires Python 3.10 or above.

You can install the current release of Pathway Live Data Framework using `pip`:

```
$ pip install -U pathway
```

To get new features and fixes before the next release, you can install the latest nightly build:

```
$ pip install --pre -U --no-cache-dir --extra-index-url https://packages.pathway.com/966431ef6ba pathway
```

Nightly builds are produced from the development branch and may be less stable than releases.

⚠️ Pathway Live Data Framework is available on MacOS and Linux. Users of other systems should run Pathway Live Data Framework on a Virtual Machine.


### Example: computing the sum of positive values in real time.<a id="example"></a>

```python
import pathway as pw

# Define the schema of your data (Optional)
class InputSchema(pw.Schema):
  value: int

# Connect to your data using connectors
input_table = pw.io.csv.read(
  "./input/",
  schema=InputSchema
)

#Define your operations on the data
filtered_table = input_table.filter(input_table.value>=0)
result_table = filtered_table.reduce(
  sum_value = pw.reducers.sum(filtered_table.value)
)

# Load your results to external systems
pw.io.jsonlines.write(result_table, "output.jsonl")

# Run the computation
pw.run()
```

Run Pathway Live Data Framework [in Google Colab](https://colab.research.google.com/drive/1aBIJ2HCng-YEUOMrr0qtj0NeZMEyRz55?usp=sharing).

You can find more examples [here](https://github.com/pathwaycom/pathway/tree/main/examples).


## Deployment<a id="deployment"></a>

### Locally<a id="running-pathway-locally"></a>

To use Pathway Live Data Framework, you only need to import it:

```python
import pathway as pw
```

Now, you can easily create your processing pipeline, and let Pathway Live Data Framework handle the updates. Once your pipeline is created, you can launch the computation on streaming data with a one-line command:

```python
pw.run()
```

You can then run your Pathway Live Data Framework project (say, `main.py`) just like a normal Python script: `$ python main.py`.
Pathway Live Data Framework comes with a monitoring dashboard that allows you to keep track of the number of messages sent by each connector and the latency of the system. The dashboard also includes log messages. 

<img src="https://d14l3brkh44201.cloudfront.net/pathway-dashboard.png" width="1326" alt="Pathway Live Data Framework dashboard"/>

Alternatively, you can use the pathway'ish version:

```
$ pathway spawn python main.py
```

Pathway Live Data Framework natively supports multithreading.
To launch your application with 3 threads, you can do as follows:
```
$ pathway spawn --threads 3 python main.py
```

To jumpstart a Pathway Live Data Framework project, you can use our [cookiecutter template](https://github.com/pathwaycom/cookiecutter-pathway).


### Docker<a id="docker"></a>

You can easily run Pathway Live Data Framework using docker.

#### Pathway Live Data Framework image

You can use the [Pathway Live Data Framework docker image](https://hub.docker.com/r/pathwaycom/pathway), using a Dockerfile:

```dockerfile
FROM pathwaycom/pathway:latest

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD [ "python", "./your-script.py" ]
```

You can then build and run the Docker image:

```console
docker build -t my-pathway-app .
docker run -it --rm --name my-pathway-app my-pathway-app
```

#### Run a single Python script

When dealing with single-file projects, creating a full-fledged `Dockerfile`
might seem unnecessary. In such scenarios, you can execute a
Python script directly using the Pathway Live Data Framework Docker image. For example:

```console
docker run -it --rm --name my-pathway-app -v "$PWD":/app pathwaycom/pathway:latest python my-pathway-app.py
```

#### Python docker image

You can also use a standard Python image and install Pathway Live Data Framework using pip with a Dockerfile:

```dockerfile
FROM --platform=linux/x86_64 python:3.10

RUN pip install -U pathway
COPY ./pathway-script.py pathway-script.py

CMD ["python", "-u", "pathway-script.py"]
```

### Kubernetes and cloud<a id="k8s"></a>

Docker containers are ideally suited for deployment on the cloud with Kubernetes.
If you want to scale your Pathway Live Data Framework application, you may be interested in our Pathway Live Data Framework for Enterprise.
Pathway Live Data Framework for Enterprise is specially tailored towards end-to-end data processing and real time intelligent analytics.
It scales using distributed computing on the cloud and supports distributed Kubernetes deployment, with external persistence setup.

You can easily deploy Pathway Live Data Framework using services like Render: see [how to deploy Pathway Live Data Framework in a few clicks](https://pathway.com/developers/user-guide/deployment/render-deploy/).

If you are interested, don't hesitate to [contact us](mailto:contact@pathway.com) to learn more.

## Performance<a id="performance"></a>

Pathway Live Data Framework is made to outperform state-of-the-art technologies designed for streaming and batch data processing tasks, including: Flink, Spark, and Kafka Streaming. It also makes it possible to implement a lot of algorithms/UDF's in streaming mode which are not readily supported by other streaming frameworks (especially: temporal joins, iterative graph algorithms, machine learning routines).

All benchmarks below are reproducible: each links to its code, setup and full results.

### Streaming and batch processing

The [WordCount and PageRank benchmarks](https://github.com/pathwaycom/pathway-benchmarks) compare Pathway Live Data Framework with Flink, Spark and Kafka Streams on online streaming, iterative graph processing and mixed batch-and-streaming workloads. Read the [benchmarking article](https://pathway.com/blog/streaming-benchmarks-pathway-fastest-engine-on-the-market) for a full discussion.

<img src="https://github.com/pathwaycom/pathway-benchmarks/raw/main/images/bm-wordcount-lineplot.png" width="1326" alt="WordCount Graph"/>

### Real-time indexing of large document collections

[serviette](https://github.com/pathwaycom/serviette), a RAG server built on Pathway, has an [indexing benchmark](https://github.com/pathwaycom/serviette/tree/main/benchmarks/realtime-data-indexing) that indexes a Wikipedia text corpus of up to 50 GB (about 26 million pages in 17 million files) into Qdrant in streaming mode, with local embeddings and 8 Pathway workers. Indexer memory is sampled throughout each run:

| Corpus | Files | Chunks | Indexing time | Peak indexer memory |
|---|---:|---:|---:|---:|
| 100 MB | 12 969 | 53 651 | 44 s | 6.86 GiB |
| 1 GB | 240 516 | 604 299 | 4.9 min | 6.82 GiB |
| 10 GB | 3 423 359 | 6 761 214 | 1.0 h | 8.16 GiB |
| 50 GB | 17 083 603 | 37 472 786 | 6.0 h | 14.65 GiB |

A 500× larger input needs 2.1× the peak memory: documents flow through the pipeline instead of accumulating in it. See the [serviette README](https://github.com/pathwaycom/serviette#benchmarks) for all corpus sizes, memory profiles and measurement notes.

### Connector throughput

The [connector benchmarks](https://github.com/pathwaycom/pathway-benchmarks/tree/main/connectors) measure the full cycle: Pathway reads a sharded CSV dataset, parses it and writes every row to the target system, which runs at its default or documented configuration. Every run is checked for completeness and integrity of the written data. Peak end-to-end throughput, out of 1, 2, 4 and 8 Pathway workers:

| Output connector | Rows | Peak throughput | Workers |
|---|---:|---:|---:|
| [QuestDB](https://github.com/pathwaycom/pathway-benchmarks/tree/main/connectors/questdb-bulk-write) | 20 M | ≈ 2 304 000 rows/s | 8 |
| [PostgreSQL](https://github.com/pathwaycom/pathway-benchmarks/tree/main/connectors/postgres-bulk-write) | 20 M | ≈ 2 055 000 rows/s | 4 |
| [ClickHouse](https://github.com/pathwaycom/pathway-benchmarks/tree/main/connectors/clickhouse-bulk-write) | 20 M | ≈ 1 742 000 rows/s | 8 |
| [RabbitMQ](https://github.com/pathwaycom/pathway-benchmarks/tree/main/connectors/rabbitmq-bulk-write) (streams) | 20 M | ≈ 1 301 000 rows/s | 4 |
| [Apache Pulsar](https://github.com/pathwaycom/pathway-benchmarks/tree/main/connectors/pulsar-bulk-write) | 20 M | ≈ 787 000 rows/s | 8 |
| [SQL Server](https://github.com/pathwaycom/pathway-benchmarks/tree/main/connectors/mssql-bulk-write) | 20 M | ≈ 343 000 rows/s | 8 |
| [MySQL](https://github.com/pathwaycom/pathway-benchmarks/tree/main/connectors/mysql-bulk-write) | 20 M | ≈ 317 000 rows/s | 4 |
| [SQLite](https://github.com/pathwaycom/pathway-benchmarks/tree/main/connectors/sqlite-bulk-write) | 20 M | ≈ 305 000 rows/s | 1 |

The [Apache Pulsar input connector benchmark](https://github.com/pathwaycom/pathway-benchmarks/tree/main/connectors/pulsar-bulk-read) drains a backlog of 20 M messages at up to ≈ 549 000 rows/s.

## Documentation and Support<a id="resources"></a>

The entire documentation of Pathway Live Data Framework is available at [pathway.com/developers/](https://pathway.com/developers/user-guide/introduction/welcome), including the [API Docs](https://pathway.com/developers/api-docs/pathway).

If you have any question, don't hesitate to [open an issue on GitHub](https://github.com/pathwaycom/pathway/issues), join us on [Discord](https://discord.com/invite/pathway), or send us an email at [contact@pathway.com](mailto:contact@pathway.com).



## 🤝 Featured Collaborations & Integrations

We build cutting-edge data processing pipelines and co-promote solutions that push the boundaries of what's possible with Python and streaming data.
Meet the people helping us shape the future of data engineering.

<div align="center">

| Project | Description |
| ------------ | ----------- |
| [Databento](https://databento.com/blog/option-greeks) | A simpler, faster way to get market data. |
| [LangChain](https://docs.langchain.com/oss/python/integrations/vectorstores/pathway) | LangChain is the platform for agent engineering. |
| [LlamaIndex](https://developers.llamaindex.ai/python/examples/retrievers/pathway_retriever/) | The developer-trusted framework for building context-aware AI agents. |
| [MinIO](https://www.min.io/) | MinIO is a high-performance, S3 compatible object store, open sourced under GNU AGPLv3 license. |
| [PaddleOCR](https://github.com/PaddlePaddle/PaddleOCR) | PaddleOCR is an industry-leading, production-ready OCR and document AI engine, offering end-to-end solutions from text extraction to intelligent document understanding. |
| [Redpanda](https://www.redpanda.com/blog/replace-kafka-redpanda-data-analysis-streaming) | Build, operate, and govern streaming and AI applications without the complexity of Kafka. |
</div>


## License<a id="license"></a>

Pathway Live Data Framework is distributed on a [BSL 1.1 License](https://github.com/pathwaycom/pathway/blob/main/LICENSE.txt) which allows for unlimited non-commercial use, as well as use of the Pathway Live Data Framework package [for most commercial purposes](https://pathway.com/license/), free of charge. Code in this repository automatically converts to Open Source (Apache 2.0 License) after 4 years. Some [public repos](https://github.com/pathwaycom) which are complementary to this one (examples, libraries, connectors, etc.) are licensed as Open Source, under the MIT license.


## Contribution guidelines<a id="contribution-guidelines"></a>

### Coding agents and skills<a id="agent-skills"></a>

If you work on this repository with a coding agent (Claude Code, Codex, Cursor and others), it picks up the project instructions from [`AGENTS.md`](AGENTS.md) (`CLAUDE.md` points to the same file).
We also maintain **skills** for common tasks in [`.agents/skills/`](.agents/skills/) — for example, adding or extending a connector, or investigating a failing or flaky test.
Each skill is a `SKILL.md` file that describes when it applies and walks the agent through the task the way the maintainers do it.

**Before you start, check whether a skill already covers what you want to do. If it does, use the skill instead of your own approach.**
In Claude Code, invoke a skill as `/<name>`; in Codex, as `$<name>`. Most agents also load a matching skill on their own.

### Libraries and connectors

If you develop a library or connector which you would like to integrate with this repo, we suggest releasing it first as a separate repo on a MIT/Apache 2.0 license. 

For all concerns regarding core Pathway Live Data Framework functionalities, Issues are encouraged. For further information, don't hesitate to engage with Pathway's [Discord community](https://discord.gg/pathway).
