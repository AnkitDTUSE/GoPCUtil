package main

import (
	"encoding/json"
	"log"
	"net"
	"sync"
	"time"

	"github.com/AnkitDTUSE/GoPCUtil/model"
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

	conn, err := net.Dial("tcp", ":3000")
	if err != nil {
		log.Fatal("Could not connect to producer:", err)
	}
	defer conn.Close()

	log.Println("Connected to producer:3000")

	workers := 15
	jobsChan := make(chan model.Job, 100)
	var wg sync.WaitGroup

	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go worker(i, jobsChan, &wg)
	}

	decoder := json.NewDecoder(conn)
	for {
		var job model.Job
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

func worker(id int, jobs <-chan model.Job, wg *sync.WaitGroup) {
	defer wg.Done()
	for job := range jobs {
		log.Printf("Worker %d job: Table=%q Name=%q Roll=%d Mark=%.2f",
			id, job.Table, job.Row.Name, job.Row.Roll, job.Row.Mark)

		
		time.Sleep(1 * time.Second)

		if db != nil {
			err := db.Table(job.Table).Create(&job.Row).Error
			if err != nil {
				log.Printf("[Worker %d] Failed to insert job into database table %q: %v", id, job.Table, err)
			} else {
				log.Printf("[Worker %d] Successfully saved job to database table %q", id, job.Table)
			}
		}

		log.Printf("[Worker %d] Finished job", id)
	}
}
