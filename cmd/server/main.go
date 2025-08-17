package main

import "github.com/EXEqT0R/simple-chat/internal/server"

func main() {
	s := server.NewServer()
	s.Start()
}
