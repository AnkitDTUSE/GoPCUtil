package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"reflect"
	"strings"
	"sync"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

var db *gorm.DB

func initDb() {
	dsn := "host=localhost user=postgres password=Ankit@123 dbname=test port=5432 sslmode=disable TimeZone=Asia/Kolkata"
	db, _ = gorm.Open(postgres.Open(dsn), &gorm.Config{})
	log.Println("Successfully connected to the database.")
}

func main() {
	initDb()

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
	jobsChan := make(chan map[string]interface{}, 100)
	var wg sync.WaitGroup

	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go worker(i, jobsChan, &wg)
	}

	decoder := json.NewDecoder(conn)
	for {
		var job map[string]interface{}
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

func worker(id int, jobs <-chan map[string]interface{}, wg *sync.WaitGroup) {
	defer wg.Done()
	for job := range jobs {
		time.Sleep(1 * time.Second)
		parseAndInsert(id, job)
		log.Printf("[Worker %d] Finished job", id)
	}
}

func parseAndInsert(workerId int, jobMap map[string]interface{}) {
	// Use reflection to verify and inspect the jobMap
	v := reflect.ValueOf(jobMap)
	if v.Kind() != reflect.Map {
		log.Printf("[Worker %d] Invalid job type: expected map, got %s", workerId, v.Kind())
		return
	}

	tableVal := v.MapIndex(reflect.ValueOf("Table"))
	rowVal := v.MapIndex(reflect.ValueOf("Row"))

	if !tableVal.IsValid() || !rowVal.IsValid() {
		log.Printf("[Worker %d] Invalid job format: missing Table or Row", workerId)
		return
	}

	tableName, ok := tableVal.Interface().(string)
	if !ok {
		log.Printf("[Worker %d] Invalid Table type: expected string, got %T", workerId, tableVal.Interface())
		return
	}

	rowInterface := rowVal.Interface()
	rowMap, ok := rowInterface.(map[string]interface{})
	if !ok {
		log.Printf("[Worker %d] Invalid Row type: expected map, got %T", workerId, rowInterface)
		return
	}

	// Dynamic logging using reflection
	log.Printf("[Worker %d] Dynamic Job: Table=%q Row=%v", workerId, tableName, rowMap)

	// Translate keys to match database column names (lowercase, map 'mark' to 'marks')
	dbData := make(map[string]interface{})
	for k, val := range rowMap {
		dbCol := strings.ToLower(k)
		if dbCol == "mark" {
			dbCol = "marks" // map 'Mark' field to GORM column 'marks'
		}
		dbData[dbCol] = val
	}

	if db != nil {
		err := db.Table(tableName).Create(dbData).Error
		if err != nil {
			log.Printf("[Worker %d] Failed to insert job into database table %q: %v", workerId, tableName, err)
		} else {
			log.Printf("[Worker %d] Successfully saved job to database table %q: %v", workerId, tableName, dbData)
		}
	}
}

