package producer

import (
	"log"
	"net"
)

func main() {
	listener, err := net.Listen("tcp",":8080")

	if err!=nil{
		log.Fatal(err)
	}

	for{
		conn,err:= listener.Accept()

		if err!=nil{
			log.Fatal(err)
		}

		go createJob(conn)
	}
}