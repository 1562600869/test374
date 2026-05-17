package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	eventsFile = "events.json"
)

type Event struct {
	ID        string                 `json:"event_id"`
	Resource  string                 `json:"resource"`
	Type      string                 `json:"type"`
	Version   int                    `json:"version"`
	Data      map[string]interface{} `json:"data"`
	Timestamp int64                  `json:"timestamp"`
}

type Subscription struct {
	ID         string   `json:"id"`
	Resource   string   `json:"resource"`
	EventTypes []string `json:"event_types,omitempty"`
	Since      string   `json:"since,omitempty"`
	CreatedAt  int64    `json:"created_at"`
}

type SSEClient struct {
	id           string
	eventChan    chan Event
	done         chan struct{}
	subscription Subscription
}

type Server struct {
	eventIDs      map[string]bool
	eventIDsLock  sync.RWMutex
	subscriptions map[string]Subscription
	subsLock      sync.RWMutex
	clients       map[string]*SSEClient
	clientsLock   sync.RWMutex
	resourceChans map[string]chan Event
	chanLock      sync.RWMutex
	fileLock      sync.Mutex
	eventFile     *os.File
}

func NewServer() *Server {
	s := &Server{
		eventIDs:      make(map[string]bool),
		subscriptions: make(map[string]Subscription),
		clients:       make(map[string]*SSEClient),
		resourceChans: make(map[string]chan Event),
	}
	s.initEventFile()
	s.loadEventIDs()
	return s
}

func (s *Server) initEventFile() {
	f, err := os.OpenFile(eventsFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Fatalf("Failed to open events file: %v", err)
	}
	s.eventFile = f
}

func (s *Server) loadEventIDs() {
	f, err := os.Open(eventsFile)
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		log.Printf("Error opening events file: %v", err)
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	buf := make([]byte, 0, 1024*1024)
	scanner.Buffer(buf, 10*1024*1024)

	count := 0
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var event Event
		if err := json.Unmarshal(line, &event); err != nil {
			log.Printf("Error parsing event line: %v", err)
			continue
		}
		s.eventIDs[event.ID] = true
		count++
	}
	if err := scanner.Err(); err != nil {
		log.Printf("Error scanning events file: %v", err)
	}
	log.Printf("Loaded %d event IDs from file", count)
}

func (s *Server) appendEventToFile(event Event) error {
	s.fileLock.Lock()
	defer s.fileLock.Unlock()

	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if _, err := s.eventFile.Write(append(data, '\n')); err != nil {
		return err
	}
	return s.eventFile.Sync()
}

func (s *Server) streamEventsSince(w http.ResponseWriter, flusher http.Flusher, since string, sub Subscription) error {
	f, err := os.Open(eventsFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	buf := make([]byte, 0, 1024*1024)
	scanner.Buffer(buf, 10*1024*1024)

	sinceFound := since == ""
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var event Event
		if err := json.Unmarshal(line, &event); err != nil {
			log.Printf("Error parsing event line: %v", err)
			continue
		}

		if !sinceFound {
			if event.ID == since {
				sinceFound = true
			}
			continue
		}

		if !matchResource(sub.Resource, event.Resource) {
			continue
		}

		if len(sub.EventTypes) > 0 {
			matched := false
			for _, t := range sub.EventTypes {
				if t == event.Type {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}

		eventData, _ := json.Marshal(event)
		fmt.Fprintf(w, "id: %s\n", event.ID)
		fmt.Fprintf(w, "event: %s\n", event.Type)
		fmt.Fprintf(w, "data: %s\n\n", eventData)
		flusher.Flush()
	}

	return scanner.Err()
}

func matchResource(pattern, resource string) bool {
	if strings.HasSuffix(pattern, "/*") {
		prefix := strings.TrimSuffix(pattern, "*")
		if !strings.HasSuffix(prefix, "/") {
			prefix = prefix + "/"
		}
		return strings.HasPrefix(resource, prefix)
	}

	patternParts := strings.Split(strings.Trim(pattern, "/"), "/")
	resourceParts := strings.Split(strings.Trim(resource, "/"), "/")

	if len(patternParts) != len(resourceParts) {
		return false
	}

	for i, p := range patternParts {
		if strings.HasPrefix(p, ":") {
			continue
		}
		if p != resourceParts[i] {
			return false
		}
	}
	return true
}

func (s *Server) getOrCreateResourceChan(resource string) chan Event {
	s.chanLock.Lock()
	defer s.chanLock.Unlock()

	ch, exists := s.resourceChans[resource]
	if !exists {
		ch = make(chan Event, 1000)
		s.resourceChans[resource] = ch
		go s.processResourceEvents(resource, ch)
	}
	return ch
}

func (s *Server) processResourceEvents(resource string, ch chan Event) {
	log.Printf("Starting event processor for resource: %s", resource)
	for event := range ch {
		s.broadcastEvent(event)
	}
	log.Printf("Stopping event processor for resource: %s", resource)
}

func (s *Server) broadcastEvent(event Event) {
	s.clientsLock.RLock()
	clients := make(map[string]*SSEClient, len(s.clients))
	for k, v := range s.clients {
		clients[k] = v
	}
	s.clientsLock.RUnlock()

	for _, client := range clients {
		sub := client.subscription

		if !matchResource(sub.Resource, event.Resource) {
			continue
		}

		if len(sub.EventTypes) > 0 {
			matched := false
			for _, t := range sub.EventTypes {
				if t == event.Type {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}

		select {
		case client.eventChan <- event:
		case <-client.done:
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (s *Server) handleSubscribe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var sub Subscription
	if err := json.NewDecoder(r.Body).Decode(&sub); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}
	if sub.Resource == "" {
		http.Error(w, "Resource is required", http.StatusBadRequest)
		return
	}
	sub.ID = fmt.Sprintf("sub_%d", time.Now().UnixNano())
	sub.CreatedAt = time.Now().UnixNano() / int64(time.Millisecond)

	s.subsLock.Lock()
	s.subscriptions[sub.ID] = sub
	s.subsLock.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(sub)
}

func (s *Server) handleChange(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var event Event
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}
	if event.ID == "" || event.Resource == "" || event.Type == "" {
		http.Error(w, "event_id, resource, and type are required", http.StatusBadRequest)
		return
	}
	validTypes := map[string]bool{"create": true, "update": true, "delete": true}
	if !validTypes[event.Type] {
		http.Error(w, "Invalid event type, must be create, update, or delete", http.StatusBadRequest)
		return
	}

	s.eventIDsLock.Lock()
	if s.eventIDs[event.ID] {
		s.eventIDsLock.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"status":  "duplicate",
			"message": "Event with this ID already exists",
		})
		return
	}
	s.eventIDs[event.ID] = true
	s.eventIDsLock.Unlock()

	event.Timestamp = time.Now().UnixNano() / int64(time.Millisecond)

	if err := s.appendEventToFile(event); err != nil {
		log.Printf("Error appending event to file: %v", err)
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	ch := s.getOrCreateResourceChan(event.Resource)
	ch <- event

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":  "accepted",
		"event_id": event.ID,
	})
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	subID := r.URL.Query().Get("subscription_id")
	if subID == "" {
		http.Error(w, "subscription_id is required", http.StatusBadRequest)
		return
	}

	s.subsLock.RLock()
	sub, exists := s.subscriptions[subID]
	s.subsLock.RUnlock()
	if !exists {
		http.Error(w, "Subscription not found", http.StatusNotFound)
		return
	}

	since := r.URL.Query().Get("since")
	if since != "" {
		sub.Since = since
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming not supported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	client := &SSEClient{
		id:           fmt.Sprintf("client_%d", time.Now().UnixNano()),
		eventChan:    make(chan Event, 100),
		done:         make(chan struct{}),
		subscription: sub,
	}

	s.clientsLock.Lock()
	s.clients[client.id] = client
	s.clientsLock.Unlock()

	defer func() {
		close(client.done)
		s.clientsLock.Lock()
		delete(s.clients, client.id)
		s.clientsLock.Unlock()
	}()

	notify := r.Context().Done()
	go func() {
		<-notify
		close(client.done)
	}()

	fmt.Fprintf(w, "data: %s\n\n", `{"type":"connected","message":"SSE connection established"}`)
	flusher.Flush()

	if err := s.streamEventsSince(w, flusher, sub.Since, sub); err != nil {
		log.Printf("Error streaming historical events: %v", err)
		return
	}

	for {
		select {
		case event := <-client.eventChan:
			eventData, _ := json.Marshal(event)
			fmt.Fprintf(w, "id: %s\n", event.ID)
			fmt.Fprintf(w, "event: %s\n", event.Type)
			fmt.Fprintf(w, "data: %s\n\n", eventData)
			flusher.Flush()
		case <-client.done:
			return
		case <-time.After(30 * time.Second):
			fmt.Fprintf(w, ": heartbeat\n\n")
			flusher.Flush()
		}
	}
}

func (s *Server) handleListSubscriptions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	s.subsLock.RLock()
	defer s.subsLock.RUnlock()
	subs := make([]Subscription, 0, len(s.subscriptions))
	for _, sub := range s.subscriptions {
		subs = append(subs, sub)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(subs)
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	limit := 100
	if l := r.URL.Query().Get("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 {
			limit = n
		}
	}

	f, err := os.Open(eventsFile)
	if err != nil {
		if os.IsNotExist(err) {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode([]Event{})
			return
		}
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}
	defer f.Close()

	var lines []string
	scanner := bufio.NewScanner(f)
	buf := make([]byte, 0, 1024*1024)
	scanner.Buffer(buf, 10*1024*1024)

	for scanner.Scan() {
		line := scanner.Text()
		if len(line) > 0 {
			lines = append(lines, line)
		}
	}

	start := len(lines) - limit
	if start < 0 {
		start = 0
	}

	events := make([]Event, 0, limit)
	for i := start; i < len(lines); i++ {
		var event Event
		if err := json.Unmarshal([]byte(lines[i]), &event); err == nil {
			events = append(events, event)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(events)
}

func main() {
	server := NewServer()

	absPath, _ := filepath.Abs(eventsFile)
	log.Printf("Events will be persisted to: %s", absPath)

	http.HandleFunc("/subscriptions", server.handleSubscribe)
	http.HandleFunc("/subscriptions/list", server.handleListSubscriptions)
	http.HandleFunc("/changes", server.handleChange)
	http.HandleFunc("/events", server.handleEvents)
	http.HandleFunc("/events/list", server.handleListEvents)

	port := ":8080"
	log.Printf("CDC Server starting on %s", port)
	log.Printf("Endpoints:")
	log.Printf("  POST   /subscriptions     - Create subscription")
	log.Printf("  GET    /subscriptions/list - List all subscriptions")
	log.Printf("  POST   /changes           - Publish change event")
	log.Printf("  GET    /events            - SSE events stream")
	log.Printf("  GET    /events/list       - List recent events")
	log.Fatal(http.ListenAndServe(port, nil))
}
