package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"reflect"
	"sync"
	"time"
)

var (
	outputFile *os.File
	fileMutex  sync.Mutex
)

func main() {
	var err error
	outputFile, err = os.OpenFile("unloaded_jobs.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		log.Fatalf("Failed to open output log file: %v", err)
	}
	defer outputFile.Close()

	conn, err := net.Dial("tcp", "localhost:4000")
	if err != nil {
		log.Fatal("Could not connect to Buffer Server:", err)
	}
	defer conn.Close()

	log.Println("Connected to Buffer Server at localhost:4000")

	// Send handshake
	_, err = fmt.Fprint(conn, "CONSUMER\n")
	if err != nil {
		log.Fatal("Could not send handshake to Buffer Server:", err)
	}

	workers := 15
	jobsChan := make(chan map[string]any, 100)
	var wg sync.WaitGroup

	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go worker(i, jobsChan, &wg)
	}

	decoder := json.NewDecoder(conn)
	for {
		var job map[string]any
		err := decoder.Decode(&job)
		if err != nil {
			log.Printf("Error receiving job: %v", err)
			break
		}
		jobsChan <- job
	}

	close(jobsChan)
	log.Println("TCP receiver stopped. Waiting for workers to finish...")
	wg.Wait()
	log.Println("Consumer exiting.")
}

func worker(id int, jobs <-chan map[string]any, wg *sync.WaitGroup) {
	defer wg.Done()
	for job := range jobs {
		time.Sleep(1 * time.Second)
		unloadPayload(id, job)
		log.Printf("[Worker %d] Finished job", id)
	}
}

func unloadPayload(workerId int, jobMap map[string]any) {
	v := reflect.ValueOf(jobMap)
	if v.Kind() != reflect.Map {
		log.Printf("[Worker %d] Invalid job type: expected map, got %s", workerId, v.Kind())
		return
	}

	rowVal := v.MapIndex(reflect.ValueOf("Row"))
	if !rowVal.IsValid() {
		log.Printf("[Worker %d] Invalid job format: missing Row", workerId)
		return
	}

	rowInterface := rowVal.Interface()
	rowMap, ok := rowInterface.(map[string]any)
	if !ok {
		log.Printf("[Worker %d] Invalid Row type: expected map, got %T", workerId, rowInterface)
		return
	}

	log.Printf("[Worker %d] Unloaded payload: Name=%v, Roll=%v, Mark=%v", workerId, rowMap["Name"], rowMap["Roll"], rowMap["Mark"])

	if outputFile != nil {
		fileMutex.Lock()
		defer fileMutex.Unlock()

		logLine := fmt.Sprintf("[%s] [Worker %d] Unloaded payload: Name=%v, Roll=%v, Mark=%v\n",
			time.Now().Format(time.RFC3339), workerId, rowMap["Name"], rowMap["Roll"], rowMap["Mark"])
		if _, err := outputFile.WriteString(logLine); err != nil {
			log.Printf("[Worker %d] Failed to write to log file: %v", workerId, err)
		}
	}
}

