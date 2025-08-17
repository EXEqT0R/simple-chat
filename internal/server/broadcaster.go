package server

import "fmt"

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
