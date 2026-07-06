package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"github.com/AnkitDTUSE/GoPCUtil/channel"
)

func main() {
	log.Println("Producer started...")
	// Run the job creator reading from terminal Stdin
	go createJob(os.Stdin)

	bufferAddress := "localhost:4000"

	for {
		log.Printf("Connecting to Buffer Server at %s...", bufferAddress)
		conn, err := net.Dial("tcp", bufferAddress)
		if err != nil {
			log.Printf("Failed to connect to Buffer Server: %v. Retrying in 3 seconds...", err)
			time.Sleep(3 * time.Second)
			continue
		}

		log.Printf("Connected to Buffer Server. Sending handshake...")
		_, err = fmt.Fprint(conn, "PRODUCER\n")
		if err != nil {
			log.Printf("Failed to send handshake: %v. Reconnecting...", err)
			conn.Close()
			time.Sleep(1 * time.Second)
			continue
		}

		// Process and send jobs from local channel.Buffer
		err = sendJobs(conn)
		if err != nil {
			log.Printf("Connection error: %v. Reconnecting...", err)
		}
		conn.Close()
		time.Sleep(1 * time.Second)
	}
}

func sendJobs(conn net.Conn) error {
	encoder := json.NewEncoder(conn)
	for {
		// Read job from local buffer
		job := <-channel.Buffer

		log.Printf("Sending job for table %q to Buffer Server...", job.Table)
		err := encoder.Encode(job)
		if err != nil {
			log.Printf("Failed to send job: %v. return Job back to queue.", err)
			// Return job back to the local buffer so it can be retried
			select {
			case channel.Buffer <- job:
			default:
				go func() { channel.Buffer <- job }()
			}
			return err
		}
		log.Printf("Successfully sent job for table %q to Buffer Server", job.Table)
	}
}
