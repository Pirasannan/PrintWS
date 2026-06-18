// registry for clients + broadcast

package websocket

import "log"

//Hub maintains the set of active clients and broadcasts messages
// to the clients

type Hub struct {
	//Registered clients
	clients map[*Client]bool

	// Inbound messages from clients, to the processes/broadcast
	broadcast chan []byte

	// Register requests from new clients.
	register chan *Client

	//Unregister requests from clients.
	unregister chan *Client
}

// NewHub creates a Hub. Call Run() on it in its own goroutine.
func NewHub() *Hub {
	return &Hub{
		clients:    make(map[*Client]bool),
		broadcast:  make(chan []byte),
		register:   make(chan *Client),
		unregister: make(chan *Client),
	}
}

// Register adds a client to the hub.
func (h *Hub) Register(client *Client) {
	h.register <- client
}

// Unregister removes a client from the hub.
func (h *Hub) Unregister(client *Client) {
	h.unregister <- client
}

// Run runs the hub's central event loop. this should be called once

func (h *Hub) Run() {
	for {
		select {
		case client := <-h.register:
			h.clients[client] = true
			log.Printf("client %s connected (total: %d)", client.ID, len(h.clients))

		case client := <-h.unregister:
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				close(client.send)
				log.Printf("client %s disconected (total: %d)", client.ID, len(h.clients))
			}

		case message := <-h.broadcast:
			log.Printf("Message: %s", string(message))
			for client := range h.clients {

				select {
				case client.send <- message:
				default:
					// client's send buffer is full/stuck — drop it
					// rather than blocking the whole hub.
					close(client.send)
					delete(h.clients, client)
				}
			}
		}
	}
}
