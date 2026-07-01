package producer

import (
	"bufio"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/AnkitDTUSE/GoPCUtil/channel"
	"github.com/AnkitDTUSE/GoPCUtil/model"
)

func createJob(conn net.Conn) {
	defer conn.Close()
	reader := bufio.NewReader(conn)
	for {
		request, _ := reader.ReadString('\n')

		request = strings.TrimSpace(request)

		requestAttributes := strings.Split(string(request), " ")

		tablename := requestAttributes[0]
		name := requestAttributes[1]
		roll, _ := strconv.Atoi(requestAttributes[2])
		mark, _ := strconv.ParseFloat(requestAttributes[3], 32)

		newJob := model.Job{
			Table: tablename,
			Row:   model.Data{Name: name, Roll: roll, Mark: float32(mark)},
		}

		if len(channel.Buffer) < cap(channel.Buffer) {
			channel.Buffer <- newJob
		} else {
			fmt.Println("Buffer is full Please wait until some job is excuted :) ")
		}

	}
}
