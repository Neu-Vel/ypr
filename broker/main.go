package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const dataDir = "./data/topics"

type Message struct {
	ID        int64  `json:"id"`
	Topic     string `json:"topic"`
	Payload   string `json:"payload"`
	Timestamp int64  `json:"timestamp"`
}

type PublishRequest struct {
	Payload string `json:"payload"`
}

type MessagesResponse struct {
	Messages []Message `json:"messages"`
	Count    int       `json:"count"`
}

type AckRequest struct {
	GroupID  string `json:"group_id"`
	Offset   int64  `json:"offset"`
}

var topicMu sync.Map

func getTopicMu(topic string) *sync.Mutex {
	v, _ := topicMu.LoadOrStore(topic, &sync.Mutex{})
	return v.(*sync.Mutex)
}

func topicFilePath(topic string) string {
	return filepath.Join(dataDir, topic+".jsonl")
}

func ensureTopicFile(topic string) error {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return err
	}
	f, err := os.OpenFile(topicFilePath(topic), os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	f.Close()
	return nil
}

func appendMessage(topic string, payload string) (int64, error) {
	mu := getTopicMu(topic)
	mu.Lock()
	defer mu.Unlock()

	if err := ensureTopicFile(topic); err != nil {
		return 0, err
	}

	data, err := os.ReadFile(topicFilePath(topic))
	if err != nil {
		return 0, err
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	id := int64(0)
	if len(lines) > 0 && lines[0] != "" {
		id = int64(len(lines))
	}

	msg := Message{
		ID:        id,
		Topic:     topic,
		Payload:   payload,
		Timestamp: time.Now().UnixMilli(),
	}
	msgBytes, _ := json.Marshal(msg)

	f, err := os.OpenFile(topicFilePath(topic), os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	_, err = fmt.Fprintf(f, "%s\n", msgBytes)
	return id, err
}

func readMessages(topic string, fromOffset int64, limit int) ([]Message, error) {
	mu := getTopicMu(topic)
	mu.Lock()
	defer mu.Unlock()

	fpath := topicFilePath(topic)
	data, err := os.ReadFile(fpath)
	if err != nil {
		if os.IsNotExist(err) {
			return []Message{}, nil
		}
		return nil, err
	}

	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	var msgs []Message
	for i, line := range lines {
		if line == "" {
			continue
		}
		if int64(i) < fromOffset {
			continue
		}
		var m Message
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			continue
		}
		msgs = append(msgs, m)
		if len(msgs) >= limit {
			break
		}
	}
	return msgs, nil
}

func countMessages(topic string) int {
	fpath := topicFilePath(topic)
	data, err := os.ReadFile(fpath)
	if err != nil {
		return 0
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	count := 0
	for _, l := range lines {
		if l != "" {
			count++
		}
	}
	return count
}


func publishHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	topic := r.URL.Query().Get("topic")
	if topic == "" {
		http.Error(w, "topic required", http.StatusBadRequest)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "cannot read body", http.StatusBadRequest)
		return
	}

	var req PublishRequest
	if err := json.Unmarshal(body, &req); err != nil {
		req.Payload = string(body)
	}

	id, err := appendMessage(topic, req.Payload)
	if err != nil {
		http.Error(w, "storage error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "ok",
		"id":     id,
		"topic":  topic,
	})
}

func fetchHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	topic := r.URL.Query().Get("topic")
	if topic == "" {
		http.Error(w, "topic required", http.StatusBadRequest)
		return
	}
	offsetStr := r.URL.Query().Get("offset")
	offset, _ := strconv.ParseInt(offsetStr, 10, 64)

	limitStr := r.URL.Query().Get("limit")
	limit, _ := strconv.Atoi(limitStr)
	if limit <= 0 || limit > 1000 {
		limit = 100
	}

	msgs, err := readMessages(topic, offset, limit)
	if err != nil {
		http.Error(w, "read error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(MessagesResponse{
		Messages: msgs,
		Count:    len(msgs),
	})
}

func statusHandler(w http.ResponseWriter, r *http.Request) {
	entries, _ := os.ReadDir(dataDir)
	topics := map[string]int{}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".jsonl") {
			topic := strings.TrimSuffix(e.Name(), ".jsonl")
			topics[topic] = countMessages(topic)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "ok",
		"topics": topics,
	})
}

func main() {
	port := os.Getenv("BROKER_PORT")
	if port == "" {
		port = "8081"
	}

	if err := os.MkdirAll(dataDir, 0755); err != nil {
		log.Fatal(err)
	}

	http.HandleFunc("/publish", publishHandler)
	http.HandleFunc("/fetch", fetchHandler)
	http.HandleFunc("/status", statusHandler)

	log.Printf("Broker starting on :%s, data dir: %s", port, dataDir)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
