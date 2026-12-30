# Apache Flink for Brokoli

Run SQL scripts and jars on an [Apache Flink](https://flink.apache.org) cluster as steps of a
[Brokoli](https://github.com/Tnsor-Labs/brokoli) pipeline. The step starts the job, waits for it, and
fails with Flink's own reason when the job fails.

- **Nothing to install on your workers.** The plugin is one small program that talks to Flink over
  HTTP. It needs no Flink client, no Java and no Hadoop.
- **A long job costs nothing while it runs.** The step asks Brokoli to call it again later, so it
  holds no process and no place among the running steps, and it survives a restart of the server.
- **A job is started once.** Each job carries the attempt it belongs to. If the machine that started
  it is lost, the step finds the job again and goes on with it.
- **Nothing is left behind.** When a run is cancelled, or a step fails or times out, its jobs in
  Flink are cancelled.

Works with Flink 1.20 and 2.3 (tested), and should with 1.17 and later. Needs Brokoli 0.34.2 or later,
and for the examples Python SDK 0.15 or TypeScript SDK 0.4.

- [Install](#install)
- [Connect to your cluster](#connect-to-your-cluster)
- [Run SQL](#run-sql)
- [Run a jar](#run-a-jar)
- [Streaming jobs](#streaming-jobs)
- [How a step waits, retries and stops](#how-a-step-waits-retries-and-stops)
- [When something is wrong](#when-something-is-wrong)
- [Work on the plugin](#work-on-the-plugin)

## Install

Install it on the server, and on every worker that runs whole pipelines:

```bash
brokoli plugins install flink --from community
```

The package comes from the [community catalog](https://github.com/Tnsor-Labs/brokoli-community-plugins),
which builds it from this repository for Linux (amd64 and arm64) and macOS (arm64). To install one that you
built yourself:

```bash
scripts/package.sh linux/amd64
brokoli plugins install dist/flink-0.1.0.bkg
```

The node types are `flink_sql` and `flink_jar`.

## Connect to your cluster

Save a connection of the type `generic` with the address of the cluster's REST API, which is also
the address of Flink's web interface:

```python
from brokoli import Client

Client.from_env().save_connection(
    "flink",
    "generic",
    host="http://flink.example.com",
    port=8081,
    extra={"sql_gateway": "http://flink-sql.example.com:8083"},
)
```

```typescript
import { Client } from "@tnsor-labs/brokoli";

const client = await Client.fromEnv();
await client.saveConnection("flink", {
  type: "generic",
  host: "http://flink.example.com",
  port: 8081,
  extra: { sql_gateway: "http://flink-sql.example.com:8083" },
});
```

Or use the **Connections** page:

| Field | Value |
|---|---|
| Host | `http://flink.example.com`. Without `http://` it is `https`, so that a password is never sent in the clear by mistake. |
| Port | `8081` unless you changed it |
| Login, password | for a proxy with basic authentication in front of Flink. Leave them empty otherwise. |
| Extra | `{"sql_gateway": "http://flink-sql.example.com:8083"}` |

`sql_gateway` is the address of the
[SQL Gateway](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/table/sql-gateway/overview/),
which only `flink_sql` needs. Without it, the plugin tries port 8083 of the same host. Start one with
`./bin/sql-gateway.sh start -Dsql-gateway.endpoint.rest.address=0.0.0.0`.

`headers` in the extra adds HTTP headers to every request, for a proxy that wants a token:
`{"headers": {"Authorization": "Bearer ..."}}`.

## Run SQL

```python
from brokoli import Pipeline, plugin, sink_db

with Pipeline("daily-orders", schedule="0 3 * * *") as pipeline:
    totals = plugin(
        "Load and count the orders",
        "flink_sql",
        kind="action",
        config={
            "conn_id": "flink",
            "sql": """
                CREATE TABLE raw_orders (id BIGINT, amount DECIMAL(10, 2), day DATE)
                WITH ('connector' = 'filesystem', 'path' = 's3://lake/raw/orders', 'format' = 'json');

                CREATE TABLE orders (id BIGINT, amount DECIMAL(10, 2), day DATE)
                WITH ('connector' = 'filesystem', 'path' = 's3://lake/orders', 'format' = 'parquet');

                INSERT INTO orders SELECT * FROM raw_orders WHERE day = DATE '${interval.start|date:YYYY-MM-DD}';

                SELECT day, COUNT(*) AS orders, SUM(amount) AS amount FROM orders GROUP BY day;
            """,
            "timeout": 7200,
        },
    )
    totals >> sink_db("Save the totals", conn_id="warehouse", table="order_totals")
```

```typescript
import { Pipeline } from "@tnsor-labs/brokoli";

const pipeline = new Pipeline("daily-orders", { schedule: "0 3 * * *" });
const totals = pipeline.plugin("Load and count the orders", "flink_sql", {
  kind: "action",
  config: { conn_id: "flink", sql: "INSERT INTO orders SELECT * FROM raw_orders; SELECT COUNT(*) AS orders FROM orders" },
});
```

The statements run one after another in one session, and each waits for the job of the one before. So
a query can read what the `INSERT` above it wrote.

**What the step returns.** If the script ends with a query, or with another statement that has a
result such as `SHOW TABLES`, its rows are the output of the step, and the next step can use them. If
not, the output is one row for each job: `job_id`, `name` and `state`. The rows of a query in the
middle of a script are not kept.

| Setting | |
|---|---|
| `conn_id` | the saved connection |
| `sql` | the script. Several statements are divided at their semicolons; those in texts, comments and statement sets (`EXECUTE STATEMENT SET BEGIN ... END`) do not count. |
| `mode` | `batch`, the default, or `streaming` |
| `conf` | settings of Flink for the session, such as `{"parallelism.default": 4}` |
| `name` | what the jobs are called in Flink. The default is the id of the step. The number of the statement and the attempt are added to it. |
| `until` | `finished` or `running`: see [Streaming jobs](#streaming-jobs) |

Tables that a script creates in Flink's default catalog are gone with its session. To keep them, use a
catalog that stores them, such as Hive or JDBC.

An integer keeps its exact value up to 64 bits, and `BINARY` arrives as bytes. A `DECIMAL` is a number
in Flink's answer, so cast it to `STRING` when its last digits matter.

## Run a jar

Upload the jar once, under **Submit New Job** in Flink's web interface, and name it:

```python
plugin(
    "Sessionize the clicks",
    "flink_jar",
    kind="action",
    config={
        "conn_id": "flink",
        "jar": "clicks.jar",
        "entry_class": "com.example.Sessionize",
        "args": ["--day", "${interval.start|date:YYYY-MM-DD}"],
        "parallelism": 8,
    },
)
```

| Setting | |
|---|---|
| `conn_id` | the saved connection |
| `jar` | the name of the jar. Of several uploads with the name, the newest is taken. |
| `entry_class` | the class with `main`, if the manifest of the jar does not name it |
| `args` | the arguments of `main`, as a list |
| `parallelism` | how many parallel tasks an operator has |
| `from_savepoint` | the savepoint or checkpoint to start from |
| `allow_non_restored_state` | `true` to start although the savepoint has state that the job does not know any more |
| `conf` | settings of Flink for the job |
| `until` | `finished`, the default, or `running` |

The output is one row with `job_id`, `name` and `state`. The program names its job itself, in
`env.execute("...")`.

Flink forgets uploaded jars when it is restarted, unless `web.upload.dir` is a folder that stays.

## Streaming jobs

A streaming job does not end, so a step that waited for its end would wait for its `timeout`. With
`until: running` the step is done as soon as the job runs, and the job goes on. That is the default of
`flink_sql` with `mode: streaming`. Set it yourself for a jar.

From then on the job is Flink's: Brokoli does not watch it or stop it. Another run of the pipeline
starts a second job next to the first.

## How a step waits, retries and stops

- A step looks at its job for the first five seconds, and then every 2 to 30 seconds, less often the
  longer it takes.
- The `timeout` in the config of the step, in seconds, counts from its start and is 30 minutes unless you set it. **Set it for a
  job that takes longer.**
- If Flink does not answer while a job runs, the step waits for it to come back. A job that Flink lost
  in the meantime fails the step.
- A retry (`max_retries`) runs the whole script or jar again, as a new job. Write with upserts, or
  overwrite, if a part of the rows may be there already.
- The SQL Gateway closes a session that nobody used for ten minutes. The step uses it often enough.
  If the gateway is restarted, the step fails when statements are still to come.

## When something is wrong

| Message | What to do |
|---|---|
| `... answers without TLS: write http:// in front of the host` | The cluster speaks plain HTTP. Put `http://` in the host of the connection. |
| `the SQL Gateway, whose address is sql_gateway in the extra of the connection, does not answer` | Start the gateway, or correct its address. It is not part of the cluster's own process. |
| `the cluster has no jar "x.jar"` | The message lists the ones it has. Upload it again after a restart of Flink. |
| `job ... failed: ...` | The reason is the innermost cause. The log of the step has the whole trace. |
| `the cluster does not know the job ... any more` | Flink was restarted without high availability, or it forgot the ended job (`jobstore.expiration-time`, an hour unless changed) before the step looked again. |
| `the query changes rows that it has already returned` | The script runs with `mode: streaming`. Use `batch`, or write the result to a table. |

A setting that does not exist, or a value that cannot be right, is reported when the pipeline is
validated, before anything runs.

## Work on the plugin

It is written in Go and uses the standard library only.

```bash
go vet ./... && go test ./...                 # with a small imitation of Flink
eval "$(scripts/flink.sh start 2.3.1)"        # a real one, in Docker
go test ./... && scripts/flink.sh stop
```

`internal/action` is the part of the plugin protocol that a step needs which starts something
elsewhere, waits for it and stops it. It knows nothing of Flink. `internal/rest` is the HTTP client,
and `internal/flink` has the two steps. The protocol is described in Brokoli's
[community plugins](https://github.com/Tnsor-Labs/brokoli/blob/main/docs/community-plugins.md).

## License

[Apache-2.0](LICENSE)
