package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"strings"
)

const (
	port       = ":4000"
	bufferSize = 10
)

// Shared bounded buffer (generic map payload)
var bufferChan = make(chan map[string]interface{}, bufferSize)

func main() {
	log.Printf("Buffer server starting on %s...", port)

	listener, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Failed to listen on %s: %v", port, err)
	}
	defer listener.Close()

	log.Printf("Buffer server listening on %s", port)

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Error accepting connection: %v", err)
			continue
		}

		go handleClient(conn)
	}
}

func handleClient(conn net.Conn) {
	defer conn.Close()
	log.Printf("New client connected: %s", conn.RemoteAddr())

	reader := bufio.NewReader(conn)
	roleLine, err := reader.ReadString('\n')
	if err != nil {
		log.Printf("Error reading role from %s: %v", conn.RemoteAddr(), err)
		return
	}

	role := strings.TrimSpace(roleLine)
	switch role {
	case "PRODUCER":
		log.Printf("Client %s identified as PRODUCER", conn.RemoteAddr())
		handleProducer(conn, reader)
	case "CONSUMER":
		log.Printf("Client %s identified as CONSUMER", conn.RemoteAddr())
		handleConsumer(conn)
	default:
		log.Printf("Unknown role %q from client %s. Disconnecting.", role, conn.RemoteAddr())
		fmt.Fprintf(conn, "ERROR: Unknown role %q. Expected PRODUCER or CONSUMER.\n", role)
	}
}

func handleProducer(conn net.Conn, reader *bufio.Reader) {
	decoder := json.NewDecoder(reader)
	for {
		var job map[string]interface{}
		err := decoder.Decode(&job)
		if err != nil {
			log.Printf("Producer %s disconnected or sent invalid data: %v", conn.RemoteAddr(), err)
			break
		}

		tableName, _ := job["Table"].(string)
		log.Printf("[Buffer] Received job from producer %s for table %q. Buffer usage: %d/%d", 
			conn.RemoteAddr(), tableName, len(bufferChan), bufferSize)

		// This will block if the channel is full, applying natural TCP backpressure to the producer
		bufferChan <- job
		log.Printf("[Buffer] Job queued. Buffer usage: %d/%d", len(bufferChan), bufferSize)
	}
}

func handleConsumer(conn net.Conn) {
	encoder := json.NewEncoder(conn)
	for {
		log.Printf("[Buffer] Waiting for job to send to consumer %s...", conn.RemoteAddr())
		
		// Blocks until a job is available in the bounded buffer
		job, ok := <-bufferChan
		if !ok {
			log.Printf("[Buffer] Buffer channel closed. Disconnecting consumer %s", conn.RemoteAddr())
			return
		}

		tableName, _ := job["Table"].(string)
		log.Printf("[Buffer] Sending job (table %q) to consumer %s. Buffer usage: %d/%d", 
			tableName, conn.RemoteAddr(), len(bufferChan), bufferSize)

		err := encoder.Encode(job)
		if err != nil {
			log.Printf("Error sending job to consumer %s: %v. Returning job to buffer.", conn.RemoteAddr(), err)
			// Return job back to the bounded buffer safely
			select {
			case bufferChan <- job:
			default:
				go func() { bufferChan <- job }()
			}
			return
		}
	}
}
