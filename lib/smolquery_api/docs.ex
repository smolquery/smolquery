defmodule SmolqueryApi.Docs do
  @moduledoc """
  The HTTP API described as data, served at `GET /v1/docs.json`.

  One structured map holds what `docs/api.md` tells a human: the routes,
  the auth rule, the media types, the error envelope, and the schema types.
  Agents read this endpoint instead of the markdown. The map lives here as
  data so the JSON needs no parser and no build step; when a route changes,
  this module changes in the same commit, exactly like `docs/api.md`.

  The endpoint is deliberately unauthenticated, like `/healthz`: it holds no
  tenant data, and an agent needs the docs before it can hold a key. This is
  a stated exception to the router's "404 never reveals which routes are
  real" posture — the operator publishes the surface on purpose.
  """

  @repository "https://github.com/smolquery/smolquery"

  @spec spec() :: map()
  def spec do
    %{
      "name" => "smolquery HTTP API",
      "version" => version(),
      "api_version" => "v1",
      "repository" => @repository,
      "documentation" => "#{@repository}/blob/main/docs/api.md",
      "auth" => %{
        "scheme" => "bearer",
        "header" => "authorization: Bearer <SMOLQUERY_API_KEY>",
        "note" =>
          "Every /v1 route requires the static bearer key. " <>
            "/healthz and /v1/docs.json are open. /metrics takes the internal secret."
      },
      "errors" => %{
        "envelope" => %{"error" => %{"code" => "string", "message" => "string"}},
        "note" => "Every failure answers this envelope, body-parse failures included."
      },
      "schema_types" => [
        "INT64",
        "FLOAT64",
        "STRING",
        "BOOL",
        "TIMESTAMP",
        "TIMESTAMP_NS",
        "DATE",
        "NUMERIC(p,s)",
        "MAP(STRING, STRING)",
        "ARRAY<T>",
        "VARIANT"
      ],
      "routes" => routes()
    }
  end

  defp version do
    case Application.spec(:smolquery, :vsn) do
      nil -> "unknown"
      vsn -> List.to_string(vsn)
    end
  end

  defp routes do
    [
      %{
        "method" => "GET",
        "path" => "/healthz",
        "auth" => "none",
        "summary" => "Liveness probe."
      },
      %{
        "method" => "GET",
        "path" => "/v1/docs.json",
        "auth" => "none",
        "summary" => "This document."
      },
      %{
        "method" => "GET",
        "path" => "/metrics",
        "auth" => "internal secret (x-smolquery-internal header)",
        "summary" => "Prometheus text metrics, for operators."
      },
      %{
        "method" => "GET",
        "path" => "/v1/datasets",
        "auth" => "bearer",
        "summary" => "List datasets."
      },
      %{
        "method" => "POST",
        "path" => "/v1/datasets",
        "auth" => "bearer",
        "summary" => "Create a dataset. Idempotent.",
        "request" => %{"id" => "string"}
      },
      %{
        "method" => "GET",
        "path" => "/v1/datasets/:dataset/tables",
        "auth" => "bearer",
        "summary" => "List a dataset's tables."
      },
      %{
        "method" => "POST",
        "path" => "/v1/datasets/:dataset/tables",
        "auth" => "bearer",
        "summary" =>
          "Create a table. Re-creating with the same schema answers 200. " <>
            "A different schema answers 409, never a silent no-op.",
        "request" => %{
          "id" => "string",
          "schema" => [%{"name" => "string", "type" => "schema type", "nullable" => "boolean"}]
        }
      },
      %{
        "method" => "GET",
        "path" => "/v1/datasets/:dataset/tables/:table",
        "auth" => "bearer",
        "summary" =>
          "A table's schema, retention policy, clustering key, and partition " <>
            "count. A null partition count means the deployment default applies."
      },
      %{
        "method" => "PATCH",
        "path" => "/v1/datasets/:dataset/tables/:table",
        "auth" => "bearer",
        "summary" =>
          "Update retention, clustering, and/or partitions as one atomic " <>
            "change. An error response means none of them changed.",
        "request" => %{
          "retention" => %{"column" => "string", "ttlMs" => "positive integer, or null to clear"},
          "clustering" => ["column names; [] clears"],
          "partitions" => "positive integer, at most 64; raise-only — a lower value answers 422"
        }
      },
      %{
        "method" => "POST",
        "path" => "/v1/datasets/:dataset/tables/:table/columns",
        "auth" => "bearer",
        "summary" =>
          "Add a column, appended last and always nullable. Nothing is rewritten: " <>
            "a segment written before the add reads the column as NULL. A name the " <>
            "table has answers 409; a name it once had is a new column. Answers the " <>
            "table body.",
        "request" => %{
          "name" => "string",
          "type" => "schema type",
          "nullable" => "true, the default; false answers 422",
          "materialized" =>
            "optional SQL expression over the table's regular columns; the column is " <>
              "computed as rows land and takes no insert value (PL-61 L4)"
        }
      },
      %{
        "method" => "DELETE",
        "path" => "/v1/datasets/:dataset/tables/:table/columns/:column",
        "auth" => "bearer",
        "summary" =>
          "Drop a column. Refused for the last column, a clustering column, a column " <>
            "another is materialized from, a partition ref, or the " <>
            "retention column — clear those first. Files are not rewritten; the " <>
            "column stays visible to a read pinned at an earlier snapshot. Answers " <>
            "the table body."
      },
      %{
        "method" => "DELETE",
        "path" => "/v1/datasets/:dataset/tables/:table/segments",
        "auth" => "bearer",
        "summary" =>
          "Drops segments from a table's current snapshot by path — the " <>
            "operator route for a segment the compactor quarantined as " <>
            "permanently corrupt (T-310). Idempotent: a path already gone " <>
            "is not an error. Formalizes the loss; the file itself is " <>
            "untouched, reclaimed later by GC.",
        "request" => %{"paths" => ["store-relative segment path, at least one"]}
      },
      %{
        "method" => "POST",
        "path" => "/v1/datasets/:dataset/tables/:table/flush",
        "auth" => "bearer",
        "summary" =>
          "Seals what the buffer holds for the table now, past the seal size and age " <>
            "thresholds, and answers when those rows are in sealed segments in the " <>
            "catalog. Waits for the rows held at the call, not for later writes. " <>
            "Answers the unsealed entries and bytes before and after, summed and per " <>
            "write partition. Keeps max_live_claims and the seal backoff. 504 at the " <>
            "timeout, with the depth left: the seal goes on, and a second call waits " <>
            "on the same claims. 503 when the buffer owner changed or is down: retry.",
        "request" => %{"timeoutMs" => "optional, default 60000, at most 900000"}
      },
      %{
        "method" => "POST",
        "path" => "/v1/datasets/:dataset/tables/:table/compact",
        "auth" => "bearer",
        "summary" =>
          "Runs one compaction pass of the table now, on every storage node, " <>
            "instead of after the sweep interval. The pass keeps every limit of a " <>
            "sweep: caps, cooldowns and quarantine. Answers each node's swaps and " <>
            "more, true when the pass left work: call again until no node says more. " <>
            "409 when a forced pass of the table already runs on a node, 504 at the " <>
            "timeout (the pass goes on), 503 when a node did not answer or its pass could not run.",
        "request" => %{"timeoutMs" => "optional, default 300000, at most 900000"}
      },
      %{
        "method" => "GET",
        "path" => "/v1/datasets/:dataset/tables/:table/background",
        "auth" => "bearer",
        "summary" =>
          "Whether background work is left for the table, without reading its data. " <>
            "buffer: the unsealed entries and bytes of every write partition, owned " <>
            "and held for others, on every buffer node. compaction: " <>
            "each storage node's last pass (lastPassAt, workLeft) and lastChangeAt, " <>
            "the newest seal or compaction commit, all in epoch milliseconds. settled " <>
            "is true when no buffer node holds anything unsealed and every storage node's last pass found no work " <>
            "and began after lastChangeAt. Cheap enough to poll."
      },
      %{
        "method" => "POST",
        "path" => "/v1/flush",
        "auth" => "bearer",
        "summary" =>
          "The table flush for every table, on every buffer node at once. Answers " <>
            "each node's tables, sealed and timed out apart. 200 when all are sealed, " <>
            "504 when a table timed out, 503 when a node did not answer.",
        "request" => %{"timeoutMs" => "optional, default 60000, at most 900000"}
      },
      %{
        "method" => "POST",
        "path" => "/v1/datasets/:dataset/tables/:table/insert",
        "auth" => "bearer",
        "summary" =>
          "Streaming insert. Body is application/x-ndjson only, one JSON " <>
            "object per line. 200 means every accepted row is durable and " <>
            "queryable; rejected rows come back per index in insertErrors. " <>
            "429 with retry-after means the write path is behind; 409 ABORTED means the " <>
            "table's columns changed under this node's cache and the retry did too — retry " <>
            "the request; 503 that the buffer could not reach the catalog to check.",
        "query_params" => %{
          "insertId" =>
            "optional idempotency key; a retry with the same id and rows " <>
              "cannot double-count, except across a partition-count raise",
          "skipInvalidRows" =>
            "true (default) writes the valid rows; false writes nothing when any row " <>
              "is refused, answers 200 with insertedRows 0 and the refused rows, and " <>
              "leaves the insertId unspent"
        }
      },
      %{
        "method" => "GET",
        "path" => "/v1/connections",
        "auth" => "bearer",
        "summary" =>
          "Every registered federated connection, Postgres databases and " <>
            "DuckLakes. Passwords and S3 secrets are never returned, on this or " <>
            "any other route."
      },
      %{
        "method" => "POST",
        "path" => "/v1/connections",
        "auth" => "bearer",
        "summary" =>
          "Register a connection, replacing one of the same name. 201 for a " <>
            "new name, 200 for a replacement. The name becomes the catalog a " <>
            "federated query qualifies with, so it must be an identifier.",
        "request" => %{
          "name" => "identifier; the catalog alias a query uses",
          "host" => "hostname or address",
          "port" => "integer, default 5432",
          "database" => "database name",
          "username" => "role to connect as",
          "password" => "sealed before storage, never returned",
          "sslmode" => "libpq sslmode, default require",
          "kind" => "postgres (default) or ducklake; fixed once registered",
          "data_path" =>
            "ducklake only, required: s3:// URL or a local path under a configured root",
          "s3_key_id" => "ducklake only, optional; with s3_secret",
          "s3_secret" => "ducklake only, optional; sealed before storage, never returned",
          "s3_region" => "ducklake only, optional",
          "s3_endpoint" => "ducklake only, optional; https://host:port, or http:// for plaintext",
          "s3_url_style" => "ducklake only, optional; path or vhost"
        }
      },
      %{
        "method" => "GET",
        "path" => "/v1/connections/:name",
        "auth" => "bearer",
        "summary" => "One connection, without its password."
      },
      %{
        "method" => "PATCH",
        "path" => "/v1/connections/:name",
        "auth" => "bearer",
        "summary" =>
          "Change the fields the body names. An absent password leaves the " <>
            "stored one untouched, which is what lets a caller edit a host " <>
            "without re-entering a credential it cannot read back."
      },
      %{
        "method" => "DELETE",
        "path" => "/v1/connections/:name",
        "auth" => "bearer",
        "summary" => "Remove a connection. Removing an absent one is a 200."
      },
      %{
        "method" => "POST",
        "path" => "/v1/connections/:name/test",
        "auth" => "bearer",
        "summary" =>
          "Attach the connection in a throwaway engine and read one row " <>
            "through it (for a DuckLake, one row of its first table). 422 when " <>
            "the remote database does not answer; the reason never quotes the " <>
            "connection string or a secret."
      },
      %{
        "method" => "POST",
        "path" => "/v1/queries",
        "auth" => "bearer",
        "summary" =>
          "Synchronous query: the finished job plus its first page of rows. " <>
            "504 when the query outlives timeoutMs.",
        "request" => %{
          "query" =>
            "SQL: one SELECT, or one ALTER TABLE dataset.table ADD COLUMN [IF NOT EXISTS] name TYPE [MATERIALIZED expr] " <>
              "| DROP COLUMN [IF EXISTS] name (answers the job with statementType ALTER_TABLE and " <>
              "its ddl outcome; no rows)",
          "maxResults" => "page size, default 1000",
          "timeoutMs" => "cancel-and-504 deadline",
          "explain" =>
            "\"plan\" or \"analyze\" answers the plan text instead of rows; refused (400) for ALTER TABLE",
          "trace" => "boolean; returns phase spans on the job"
        }
      },
      %{
        "method" => "POST",
        "path" => "/v1/jobs",
        "auth" => "bearer",
        "summary" => "The same query as an async job. Returns the job pending."
      },
      %{
        "method" => "GET",
        "path" => "/v1/jobs/:id",
        "auth" => "bearer",
        "summary" => "Job status and stats. Answers from durable history after the result TTL."
      },
      %{
        "method" => "GET",
        "path" => "/v1/jobs/:id/results",
        "auth" => "bearer",
        "summary" =>
          "Page a finished job's rows with max_results and page_token. " <>
            "410 once results expire; 404 for an unknown job."
      },
      %{
        "method" => "DELETE",
        "path" => "/v1/jobs/:id",
        "auth" => "bearer",
        "summary" => "Cancel. Cancelling a finished job still answers 200."
      }
    ]
  end
end
