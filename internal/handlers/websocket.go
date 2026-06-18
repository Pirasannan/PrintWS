// HTTP -> WS upgrade glue

package handlers

import (
	"log"
	"net/http"

	"github.com/gorilla/websocket"

	wsinternal "github.com/pirasannan/PrintWS/internal/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		// TODO: lock this down before production — see note below.
		return true
	},
}

// ServeWS upgrades the HTTP connection to a WebSocket and registers
// the resulting client with the given hub.
func ServeWS(hub *wsinternal.Hub, w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("upgrade error: %v", err)
		return
	}

	// For now, identity comes from a query param, e.g. ws://host/ws?id=printer-1
	// You'll likely replace this with something more robust (auth token,
	// device-registered UUID, etc.) once the printing agent side exists.
	id := r.URL.Query().Get("id")
	if id == "" {
		id = conn.RemoteAddr().String()
	}

	client := wsinternal.NewClient(hub, conn, id)
	hub.Register(client)

	// Each pump runs in its own goroutine, per gorilla's documented pattern.
	go client.WritePump()
	go client.ReadPump()
}
