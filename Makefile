CONFIG_VARS := HTTP_ADDR HTTP_READ_TIMEOUT HTTP_READ_HEADER_TIMEOUT HTTP_WRITE_TIMEOUT \
	HTTP_IDLE_TIMEOUT LOG_LEVEL SHUTDOWN_TIMEOUT DATABASE_URL DATABASE_MAX_CONNS \
	DATABASE_MIN_CONNS DATABASE_MAX_CONN_LIFETIME DATABASE_CONNECT_TIMEOUT \
	DATABASE_QUERY_TIMEOUT OTEL_SERVICE_NAME OTEL_RESOURCE_ATTRIBUTES \
	POSITION_CHECK_INTERVAL POSITION_STALE_AFTER POSITION_WORKERS POSITION_QUEUE_SIZE \
	POSITION_STREAM_BUFFER POSITION_STREAM_DRAIN_TIMEOUT \
	GRPC_ADDR PUSH_GRPC_ADDR PUSH_REQUEST_TIMEOUT PUSH_ATTEMPT_TIMEOUT \
	PUSH_RETRY_MAX_ATTEMPTS PUSH_BACKOFF_INITIAL PUSH_BACKOFF_MAX PUSH_BACKOFF_MULTIPLIER PUSH_BACKOFF_JITTER \
	PUSH_RATE_LIMIT_RPS PUSH_RATE_LIMIT_BURST PUSH_BREAKER_FAILURE_THRESHOLD PUSH_BREAKER_OPEN_TIMEOUT \
	PUSH_BREAKER_SUCCESS_THRESHOLD BROKER_ATTEMPT_TIMEOUT BROKER_RETRY_MAX_ATTEMPTS BROKER_BACKOFF_INITIAL \
	BROKER_BACKOFF_MAX BROKER_BACKOFF_MULTIPLIER BROKER_BACKOFF_JITTER OUTBOX_POLL_INTERVAL OUTBOX_BATCH_SIZE \
	BROKER_BROKERS BROKER_REQUEST_TIMEOUT TRIP_EVENTS_TOPIC TRIP_COMMANDS_TOPIC \
	TRIP_COMMANDS_DLQ_TOPIC CONSUMER_GROUP CONSUMER_WORKERS \
	OTEL_EXPORTER_OTLP_ENDPOINT OTEL_EXPORTER_OTLP_PROTOCOL OTEL_TRACES_SAMPLER OTEL_TRACES_SAMPLER_ARG \
	OTEL_EXPORTER_OTLP_TIMEOUT OTEL_BSP_EXPORT_TIMEOUT OTEL_METRIC_EXPORT_INTERVAL \
	OTEL_METRIC_EXPORT_TIMEOUT

$(foreach name,$(CONFIG_VARS),$(eval ENV_ORIGIN_$(name) := $(origin $(name))))
$(foreach name,$(CONFIG_VARS),$(if $(findstring environment,$(ENV_ORIGIN_$(name))),$(eval ENV_VALUE_$(name) := $($(name)))))

include .env.example
-include .env

$(foreach name,$(CONFIG_VARS),$(if $(findstring environment,$(ENV_ORIGIN_$(name))),$(eval $(name) := $(ENV_VALUE_$(name)))))

export

IMAGE ?= trip-service:lab5

.PHONY: build docker-build generate lint migrate migrate-down run test test-integration

build:
	go build ./...

docker-build:
	docker build --tag "$(IMAGE)" .

generate:
	go tool oapi-codegen --config oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	@plugins=$$(mktemp -d) && trap 'rm -rf "$$plugins"' EXIT && \
		go build -o "$$plugins/protoc-gen-go" google.golang.org/protobuf/cmd/protoc-gen-go && \
		go build -o "$$plugins/protoc-gen-go-grpc" google.golang.org/grpc/cmd/protoc-gen-go-grpc && \
		protoc -I contracts/proto \
			--plugin=protoc-gen-go="$$plugins/protoc-gen-go" \
			--plugin=protoc-gen-go-grpc="$$plugins/protoc-gen-go-grpc" \
			--go_out=internal/generated --go_opt=paths=source_relative \
			--go_opt=Mpush/v1/push.proto=github.com/Nse09940/template/internal/generated/push/v1 \
			--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
			--go-grpc_opt=Mpush/v1/push.proto=github.com/Nse09940/template/internal/generated/push/v1 \
			contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto
	go generate ./internal/...

lint:
	golangci-lint run

migrate:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" up

migrate-down:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" down

run:
	go run ./cmd/trip-service

test:
	go test -race -count=2 -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

test-integration:
	go test -race -count=2 -tags=integration ./...
