package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"strings"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

const (
	port       = ":4000"
	bufferSize = 10
)

// Shared bounded buffer (generic map payload)
var bufferChan = make(chan map[string]any, bufferSize)

var db *gorm.DB

type Job struct {
	Name string  `gorm:"column:name"`
	Roll int     `gorm:"primaryKey;column:roll"`
	Mark float32 `gorm:"column:marks"`
}

func (Job) TableName() string {
	return "jobs"
}

func initDB() {
	dsn := "host=localhost user=postgres password=Ankit@123 dbname=test port=5432 sslmode=disable TimeZone=Asia/Kolkata"
	var err error
	db, err = gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		log.Printf("Failed to connect to database: %v", err)
		return
	}
	log.Println("Successfully connected to the database from Buffer.")
	err = db.AutoMigrate(&Job{})
	if err != nil {
		log.Printf("Failed to auto-migrate jobs table: %v", err)
	}
}

func saveJobToDB(job map[string]any) {
	if db == nil {
		return
	}
	rowMap, ok := job["Row"].(map[string]any)
	if !ok {
		log.Printf("Invalid job structure, Row field missing or not a map: %v", job)
		return
	}
	name, _ := rowMap["Name"].(string)
	rollFloat, _ := rowMap["Roll"].(float64)
	roll := int(rollFloat)
	markFloat, _ := rowMap["Mark"].(float64)
	mark := float32(markFloat)

	dbJob := Job{
		Name: name,
		Roll: roll,
		Mark: mark,
	}

	err := db.Save(&dbJob).Error
	if err != nil {
		log.Printf("Failed to save job to DB: %v", err)
	} else {
		log.Printf("Successfully saved job to DB: %+v", dbJob)
	}
}

func main() {
	log.Printf("Buffer server starting on %s...", port)
	initDB()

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
		var job map[string]any
		err := decoder.Decode(&job)
		if err != nil {
			log.Printf("Producer %s disconnected or sent invalid data: %v", conn.RemoteAddr(), err)
			break
		}

		saveJobToDB(job)

		log.Printf("[Buffer] Received job from producer %s. Buffer usage: %d/%d",
			conn.RemoteAddr(), len(bufferChan), bufferSize)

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

		log.Printf("[Buffer] Sending job to consumer %s. Buffer usage: %d/%d",
			conn.RemoteAddr(), len(bufferChan), bufferSize)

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

// db persistence logic has been incorporated into saveJobToDB called by handleProducer
