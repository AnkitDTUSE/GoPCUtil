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
		fmt.Println("Enter new tuple as --> name roll marks")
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
		if len(requestAttributes) < 3 {
			fmt.Println("Expected format --> name roll marks")
			continue
		}

		name := requestAttributes[0]

		roll, _ := strconv.Atoi(requestAttributes[1])

		mark, _ := strconv.ParseFloat(requestAttributes[2], 32)

		newJob := model.Job{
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
