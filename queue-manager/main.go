package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
)

const stateFile = "./data/offsets.json"

type GroupState struct {
	Offset    int64     `json:"offset"`
	UpdatedAt time.Time `json:"updated_at"`
}

type State struct {
	mu      sync.RWMutex
	Groups  map[string]map[string]*GroupState `json:"groups"`
	Brokers map[string]string                 `json:"brokers"`
}

var state = &State{
	Groups:  make(map[string]map[string]*GroupState),
	Brokers: make(map[string]string),
}

func loadState() {
	data, err := os.ReadFile(stateFile)
	if err != nil {
		return
	}
	var loaded struct {
		Groups  map[string]map[string]*GroupState `json:"groups"`
		Brokers map[string]string                 `json:"brokers"`
	}
	if err := json.Unmarshal(data, &loaded); err != nil {
		log.Printf("warn: could not parse state: %v", err)
		return
	}
	if loaded.Groups != nil {
		state.Groups = loaded.Groups
	}
	if loaded.Brokers != nil {
		state.Brokers = loaded.Brokers
	}
	log.Println("State loaded from", stateFile)
}

func saveState() {
	if err := os.MkdirAll("./data", 0755); err != nil {
		log.Printf("error creating data dir: %v", err)
		return
	}
	state.mu.RLock()
	defer state.mu.RUnlock()
	data, err := json.MarshalIndent(map[string]interface{}{
		"groups":  state.Groups,
		"brokers": state.Brokers,
	}, "", "  ")
	if err != nil {
		log.Printf("error marshaling state: %v", err)
		return
	}
	_ = os.WriteFile(stateFile, data, 0644)
}

func getOrCreateGroup(topic, groupID string) *GroupState {
	if _, ok := state.Groups[topic]; !ok {
		state.Groups[topic] = make(map[string]*GroupState)
	}
	if _, ok := state.Groups[topic][groupID]; !ok {
		state.Groups[topic][groupID] = &GroupState{Offset: 0}
	}
	return state.Groups[topic][groupID]
}

func offsetGetHandler(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	groupID := r.URL.Query().Get("group_id")
	if topic == "" || groupID == "" {
		http.Error(w, "topic and group_id required", http.StatusBadRequest)
		return
	}

	state.mu.RLock()
	gs := getOrCreateGroup(topic, groupID)
	offset := gs.Offset
	state.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"topic":    topic,
		"group_id": groupID,
		"offset":   offset,
	})
}

func ackHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, _ := io.ReadAll(r.Body)
	var req struct {
		Topic   string `json:"topic"`
		GroupID string `json:"group_id"`
		Offset  int64  `json:"offset"`
	}
	if err := json.Unmarshal(body, &req); err != nil || req.Topic == "" || req.GroupID == "" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	state.mu.Lock()
	gs := getOrCreateGroup(req.Topic, req.GroupID)
	newOffset := req.Offset + 1
	if newOffset > gs.Offset {
		gs.Offset = newOffset
		gs.UpdatedAt = time.Now()
	}
	state.mu.Unlock()

	saveState()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":     "ok",
		"new_offset": newOffset,
	})
}

func registerBrokerHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, _ := io.ReadAll(r.Body)
	var req struct {
		BrokerID string `json:"broker_id"`
		URL      string `json:"url"`
	}
	if err := json.Unmarshal(body, &req); err != nil || req.BrokerID == "" || req.URL == "" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	state.mu.Lock()
	state.Brokers[req.BrokerID] = req.URL
	state.mu.Unlock()
	saveState()

	log.Printf("Broker registered: %s -> %s", req.BrokerID, req.URL)
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, `{"status":"ok"}`)
}

func statusHandler(w http.ResponseWriter, r *http.Request) {
	state.mu.RLock()
	defer state.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"groups":  state.Groups,
		"brokers": state.Brokers,
	})
}

func reserveHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, _ := io.ReadAll(r.Body)
	var req struct {
		Topic   string `json:"topic"`
		GroupID string `json:"group_id"`
		Count   int    `json:"count"`
	}
	if err := json.Unmarshal(body, &req); err != nil || req.Topic == "" || req.GroupID == "" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	if req.Count <= 0 {
		req.Count = 10
	}

	state.mu.Lock()
	gs := getOrCreateGroup(req.Topic, req.GroupID)
	fromOffset := gs.Offset
	gs.Offset += int64(req.Count)
	gs.UpdatedAt = time.Now()
	state.mu.Unlock()

	saveState()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"topic":       req.Topic,
		"group_id":    req.GroupID,
		"from_offset": fromOffset,
		"count":       req.Count,
	})
}

func returnUnusedHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, _ := io.ReadAll(r.Body)
	var req struct {
		Topic         string `json:"topic"`
		GroupID       string `json:"group_id"`
		UnusedOffset  int64  `json:"unused_offset"`
	}
	if err := json.Unmarshal(body, &req); err != nil || req.Topic == "" || req.GroupID == "" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	state.mu.Lock()
	gs := getOrCreateGroup(req.Topic, req.GroupID)
	if req.UnusedOffset < gs.Offset {
		gs.Offset = req.UnusedOffset
		gs.UpdatedAt = time.Now()
	}
	state.mu.Unlock()

	saveState()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{"status": "ok"})
}

func main() {
	port := os.Getenv("QM_PORT")
	if port == "" {
		port = "8080"
	}

	loadState()

	http.HandleFunc("/offset", offsetGetHandler)
	http.HandleFunc("/ack", ackHandler)
	http.HandleFunc("/reserve", reserveHandler)
	http.HandleFunc("/return-unused", returnUnusedHandler)
	http.HandleFunc("/register-broker", registerBrokerHandler)
	http.HandleFunc("/status", statusHandler)

	log.Printf("Queue Manager starting on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
