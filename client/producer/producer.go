package main

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
)

func main() {
	conn, err := net.Dial("tcp", "localhost:8080")
	if err != nil {
		os.Exit(1)
	}
	defer conn.Close()

	req := map[string]string{
		"action":    "publish",
		"queueName": "testQueue",
		"body":      "Message 2",
	}

	if err := json.NewEncoder(conn).Encode(req); err != nil {
		os.Exit(1)
	}

	var resp map[string]string
	if err := json.NewDecoder(conn).Decode(&resp); err == nil {
		fmt.Println("Broker response:", resp)
	}
}
