package main

import (
	"encoding/json"
	"log"
	"net"
	"os"

	"github.com/AnkitDTUSE/GoPCUtil/channel"
)

func main() {
	log.Println("Producer started...")
	// Run the job creator reading from terminal Stdin
	go createJob(os.Stdin)

	listener, err := net.Listen("tcp", ":3000")
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()

	log.Println("server started:8085")

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Error while accepting: %v", err)
			continue
		}

		go handleConsumer(conn)
	}
}

func handleConsumer(conn net.Conn) {
	defer conn.Close()
	log.Printf("Consumer connected: %s", conn.RemoteAddr())

	encoder := json.NewEncoder(conn)
	for {
		job := <-channel.Buffer

		err := encoder.Encode(job)
		if err != nil {
			log.Printf("Error sending job to consumer %s: %v. Re-queueing job.", conn.RemoteAddr(), err)
			// Return job back to the buffer
			select {
			case channel.Buffer <- job:
			default:
				go func() { channel.Buffer <- job }()
			}
			return
		}
	}
}
