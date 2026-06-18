// wires all together

package main

import (
	"log"
	"net/http"

	"github.com/pirasannan/PrintWS/internal/handlers"
	"github.com/pirasannan/PrintWS/internal/websocket"
)

func main() {
	hub := websocket.NewHub()
	go hub.Run()

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {

		handlers.ServeWS(hub, w, r)
	})

	// Serve the test client at
	fs := http.FileServer(http.Dir("web/static"))
	http.Handle("/", fs)

	addr := ":8080"
	log.Printf("Starting server at %s\n", addr)
	if err := http.ListenAndServe(addr, nil); err != nil {
		log.Fatalf("server failed: %v", err)
	}

}
