package main

import (
	"bufio"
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

func (s *Server) broadcaster() {
	for {
		message := <-s.broadcast
		s.mu.Lock()
		for clientID, conn := range s.clients {
			_, err := conn.Write([]byte(fmt.Sprintf("[Broadcast] %s\n", message)))
			if err != nil {
				fmt.Printf("Error sending to client %d: %v\n", clientID, err)
				conn.Close()
				delete(s.clients, clientID)
			}
		}
		s.mu.Unlock()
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

func (s *Server) handleClient(conn net.Conn, clientID int) {
	defer conn.Close()

	//adding client to the map
	s.mu.Lock()
	s.clients[clientID] = conn
	s.mu.Unlock()

	//welcoming new user
	welcome := fmt.Sprintf("Welcome! You are Client %d\n", clientID)
	conn.Write([]byte(welcome))

	defer func() {
		s.mu.Lock()
		delete(s.clients, clientID) //delete client from the map after disconnect
		s.activeClients--
		fmt.Printf("[Client %d] Disconnected (%d active)\n", clientID, s.activeClients)
		s.mu.Unlock()

		// Notify others that this user has left
		leaveMessage := fmt.Sprintf("Client %d left the chat", clientID)
		s.broadcast <- leaveMessage
	}()

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		message := scanner.Text()
		fmt.Printf("[Client %d] Message: %s\n", clientID, message)
		broadcastMessage := fmt.Sprintf("[Client %d] %s", clientID, message)
		s.broadcast <- broadcastMessage

		if message == "exit" {
			break
		}
	}
}

func main() {
	server := NewServer()
	server.Start()
}
