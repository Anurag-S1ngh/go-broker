package main

import (
	"encoding/json"
	"fmt"
	"net"
	"time"

	"github.com/Anurag-S1ngh/go-broker/broker"
	"github.com/google/uuid"
)

type Packet struct {
	Action    string `json:"action"`    // publish or consume or ack
	QueueName string `json:"queueName"` // QueueName
	Body      string `json:"body"`
	MessageID string `json:"messageID"`
	Retry     int    `json:"retry"`
}

func main() {
	broker := broker.NewBroker()
	ln, err := net.Listen("tcp", ":8080")
	if err != nil {
		fmt.Println("error", err)
		return
	}

	for {
		conn, err := ln.Accept()
		if err != nil {
			fmt.Println("error", err)
			continue
		}

		go handleConnection(conn, broker)

	}
}

func handleConnection(conn net.Conn, b *broker.Broker) {
	defer conn.Close()

	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)

	for {
		var p Packet
		if err := decoder.Decode(&p); err != nil {
			fmt.Println("error while decoding", err)
			if err.Error() == "EOF" {
				fmt.Println("client disconnected")
				return
			}
			fmt.Println("decode error", err)
			encoder.Encode(map[string]string{"error": "invlaid format"})
			continue
		}

		switch p.Action {
		case "publish":
			msg := &broker.Message{
				ID:        uuid.NewString(),
				Body:      []byte(p.Body),
				Timestamp: time.Now(),
				QueueName: p.QueueName,
				Retry:     p.Retry,
			}
			b.AddQueue(p.QueueName)
			b.Publish(p.QueueName, msg)

			encoder.Encode(map[string]string{
				"status": "ok",
			})

		case "consume":
			go b.Consume(p.QueueName, func(msg *broker.Message) {
				encoder.Encode(map[string]string{
					"message":   string(msg.Body),
					"messageID": msg.ID,
				})
			})

		case "ack":
			b.Ack(p.MessageID)
			encoder.Encode(map[string]string{"status": "acknowledged"})

		default:
			encoder.Encode(map[string]string{"error": "invalid action"})
		}
	}
}
