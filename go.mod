module git.xsenth.com/neosenth/vihi-notification-service

go 1.25.1

require (
	connectrpc.com/connect v1.19.1
	connectrpc.com/grpcreflect v1.3.0
	git.xsenth.com/neosenth/vihi-gen-go v0.0.96
	github.com/BurntSushi/toml v1.6.0
	github.com/google/uuid v1.6.0
	github.com/jmoiron/sqlx v1.4.0
	github.com/lib/pq v1.10.9
	github.com/nats-io/nats.go v1.49.0
	github.com/nicksnyder/go-i18n/v2 v2.6.1
	github.com/redis/go-redis/v9 v9.7.3
	golang.org/x/net v0.47.0
	golang.org/x/oauth2 v0.28.0
	golang.org/x/text v0.32.0
)

require (
	cloud.google.com/go/compute/metadata v0.6.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/dgryski/go-rendezvous v0.0.0-20200823014737-9f7001d12a5f // indirect
	github.com/klauspost/compress v1.18.2 // indirect
	github.com/nats-io/nkeys v0.4.12 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	golang.org/x/crypto v0.46.0 // indirect
	golang.org/x/sys v0.39.0 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

replace git.xsenth.com/neosenth/vihi-gen-go => ../vihi-proto-registry/gen/go
