package main

import (
	"log"
	"net"
)

func main() {
	conn,err := net.Dial("tcp",":8080")
	if err!=nil{
		log.Fatal(err)
	}

	workers:=15

	for i:=0;i<workers;i++{
		
	}

	
}