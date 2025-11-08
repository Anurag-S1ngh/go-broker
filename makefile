main:
	@go run ./cmd/main.go

producer:
	@go run ./client/producer/producer.go

consumer:
	@go run ./client/consumer/consumer.go
