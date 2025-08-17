package server

import (
	"bufio"
	"fmt"
	"net"
)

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

	// Handle incoming messages from the client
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
