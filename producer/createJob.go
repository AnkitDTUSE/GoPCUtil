package main

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/AnkitDTUSE/GoPCUtil/channel"
	"github.com/AnkitDTUSE/GoPCUtil/model"
)

func createJob(r io.Reader) {
	reader := bufio.NewReader(r)
	for {
		fmt.Println("Enter new tuple as --> table name roll marks")
		fmt.Print("-> ")
		request, err := reader.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				return
			}
			fmt.Printf("Error reading input: %v\n", err)
			return
		}

		request = strings.TrimSpace(request)
		if request == "" {
			continue
		}

		requestAttributes := strings.Split(request, " ")
		if len(requestAttributes) < 4 {
			fmt.Println("Expected format --> table name roll marks")
			continue
		}

		tablename := requestAttributes[0]
		name := requestAttributes[1]

		roll, _ := strconv.Atoi(requestAttributes[2])

		mark, _ := strconv.ParseFloat(requestAttributes[3], 32)

		newJob := model.Job{
			Table: tablename,
			Row:   model.Data{Name: name, Roll: roll, Mark: float32(mark)},
		}

		select {
		case channel.Buffer <- newJob:
			fmt.Println("Job added to buffer")
		default:
			fmt.Println("Buffer is full. Please wait until some job is executed :)")
		}
	}
}
