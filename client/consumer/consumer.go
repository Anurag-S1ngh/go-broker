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

	encoder := json.NewEncoder(conn)
	decoder := json.NewDecoder(conn)

	req1 := map[string]string{
		"action":    "consume",
		"body":      "",
		"queueName": "testQueue",
		"messageID": "",
	}

	if err := encoder.Encode(req1); err != nil {
		os.Exit(1)
	}

	for {
		var resp map[string]string
		if err := decoder.Decode(&resp); err != nil {
			fmt.Println("error: ", err)
			break
		}
		fmt.Println("Broker response:", resp)
		if _, ok := resp["message"]; ok {
			ack := map[string]string{
				"action":    "ack",
				"messageID": resp["messageID"],
			}
			if err := encoder.Encode(ack); err != nil {
				fmt.Println("failed to send ack", err)
			}
		}
	}
}
