// connected client + its pumps

package websocket

import (
	gorilla "github.com/gorilla/websocket" // Aliasing to prevent package name conflict
	"log"
	"time"
)

const (
	//Time allocated to write a message to peer
	writeWait = 10 * time.Second

	//Time allowed to read pong from peer.
	pongWait = 60 * time.Second

	//Maximum message size alowed from peer
	maxMessageSize = 512 * 1024 //512KB

	// Send pings to peer with this period. Must be less than pongWait.
	pingPeriod = (pongWait * 9) / 10
)

// Client is the middleman between the websocket connection
type Client struct {
	hub *Hub

	conn *gorilla.Conn

	//Buffered channel of outbound message
	send chan []byte

	//optional identifier - useful later for routing to specific
	//printin agent rather than boradcasting to everyone
	ID string
}

// New Client creates a Client - wrapping the given connection
func NewClient(hub *Hub, conn *gorilla.Conn, id string) *Client {
	return &Client{
		hub:  hub,
		conn: conn,
		send: make(chan []byte, 256),
		ID:   id,
	}
}

// readPump pumps messages from the websocket connection to the hub
// The application runs readPump in a per-connection goroutine. It ensures
// there is at most one reader on a connection by executing all reads here.
func (c *Client) ReadPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()
	c.conn.SetReadLimit(maxMessageSize)
	c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			if gorilla.IsUnexpectedCloseError(err,
				gorilla.CloseGoingAway,
				gorilla.CloseAbnormalClosure) {
				log.Printf("client %s read error: %v", c.ID, err)
			}
			break
		}
		log.Printf("client %s sent message: %s", c.ID, string(message))
		// Hand the raw message to the hub for routing/broadcast
		c.hub.broadcast <- message
	}
}

//writePump pumps messages from the hub to the websocket connection.

//goroutine running writePump is started for each connection. It ensures
//theres is at moset one writer to a connection by executing all wrotes here.

func (c *Client) WritePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				// The hub closed the channel; tell the peer and stop.
				c.conn.WriteMessage(gorilla.CloseMessage, []byte{})
				return
			}

			if err := c.conn.WriteMessage(gorilla.TextMessage, message); err != nil {
				log.Printf("client %s write error: %v", c.ID, err)
				return
			}

		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(gorilla.PingMessage, nil); err != nil {
				return
			}
		}
	}
}
