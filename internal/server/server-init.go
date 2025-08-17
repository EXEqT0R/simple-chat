package server

import (
	"fmt"
	"net"
	"sync"
)

type Server struct {
	mu            sync.Mutex
	clientCounter int
	activeClients int
	clients       map[int]net.Conn
	broadcast     chan string
}

func NewServer() *Server {
	return &Server{
		clients:   make(map[int]net.Conn),
		broadcast: make(chan string, 10),
	}
}

func (s *Server) Start() {
	fmt.Println("Starting server on port 8080...")

	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		panic(err)
	}
	defer listener.Close()
	fmt.Println("Server is listening...")

	go s.broadcaster()

	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Printf("Error accepting connection: %v\n", err)
			continue
		}

		s.mu.Lock()
		s.clientCounter++
		s.activeClients++
		clientID := s.clientCounter
		fmt.Printf("[Client %d] Connected (%d active)\n", clientID, s.activeClients)
		s.mu.Unlock()
		joinMessage := fmt.Sprintf("Client %d has joined the chat", clientID)
		s.broadcast <- joinMessage
		go s.handleClient(conn, clientID)
	}
}
