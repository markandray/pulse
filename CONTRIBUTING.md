# Contributing to Pulse

Bug reports, questions and pull requests are welcome. Pulse is a small project
with one maintainer, so please open an issue before starting anything larger
than a clear bug fix.

Good places to start are the
[limitations and next steps](README.md#limitations-and-next-steps) in the README.

## Report a bug

[Open an issue](https://github.com/markandray/pulse/issues/new) with:

- what you did, what you expected and what happened
- how you ran Pulse: MongoDB only, or the full kind deployment
- relevant logs from the Pulse pods or process

## Set up

You need the Go version in [go.mod](go.mod) or newer, and Docker for MongoDB
and Kafka.
Fork and clone the repository, then start a throwaway MongoDB:

```bash
docker run --rm -d --name pulse-mongo -p 127.0.0.1:27017:27017 mongo:7
```

Run one instance without Kafka or Kubernetes:

```bash
go run ./cmd/server
```

Open <http://localhost:8080/?room=demo>. Without `KAFKA_BROKERS` the server
orders events itself and saves boards to MongoDB. This is enough for most work
on the hub, store and web client. Changes to the event log, or to how pods work
together, also need the
[full deployment](README.md#run-it).

Stop MongoDB with `docker stop pulse-mongo`. This deletes its data.

## Check your change

CI runs these checks on every pull request:

```bash
gofmt -l .
go mod tidy -diff
go vet ./...
go test -race ./...
```

`gofmt` and `go mod tidy -diff` should print nothing. CI also builds the Docker
image, then lints and renders the Helm chart.

**Some tests skip when a service is not running.** `internal/store` needs
MongoDB and `internal/eventlog` needs Kafka on `localhost:9092`. Start the one
your change touches. In CI these tests fail instead of skipping.

```bash
docker run --rm -d --name pulse-kafka -p 127.0.0.1:9092:9092 apache/kafka:3.9.0
```

Kafka takes a few seconds to start. Stop it with `docker stop pulse-kafka`.

No automated test covers broker restarts or lost connections. If your change
affects them, follow [Try breaking it](README.md#try-breaking-it) on the kind
deployment and describe the result in the pull request.

## Conventions

- One hub goroutine owns all room state. Reach it through channels, not a mutex
  ([decision 1](DECISIONS.md#1-hub-goroutine-owns-all-room-state)).
- Do not use `time.Sleep` to synchronize tests
  ([decision 13](DECISIONS.md#13-testing-concurrent-code-without-sleeps)).
- Record design changes in [DECISIONS.md](DECISIONS.md) with the context,
  decision, alternatives and trade-off.

## Open a pull request

- Keep it to one change and explain why it is needed.
- Add a test for a bug fix or new behavior.
- Say how you checked it, including anything you could not test.

Contributions are released under the [MIT License](LICENSE).
