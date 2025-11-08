package broker

import (
	"time"
)

type Message struct {
	ID         string
	Body       []byte
	RetryCount int
	Retry      int
	Ack        bool
	Timestamp  time.Time
	QueueName  string
}

type Queue struct {
	ID       string
	Messages chan *Message
}
