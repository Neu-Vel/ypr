package sdk

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

type Config struct {
	BrokerURL       string
	QueueManagerURL string
	HTTPTimeout     time.Duration
}

func DefaultConfig(brokerURL, qmURL string) Config {
	return Config{
		BrokerURL:       brokerURL,
		QueueManagerURL: qmURL,
		HTTPTimeout:     10 * time.Second,
	}
}

type Message struct {
	ID        int64  `json:"id"`
	Topic     string `json:"topic"`
	Payload   string `json:"payload"`
	Timestamp int64  `json:"timestamp"`
}

type Publisher struct {
	cfg    Config
	client *http.Client
}

func NewPublisher(cfg Config) *Publisher {
	return &Publisher{
		cfg:    cfg,
		client: &http.Client{Timeout: cfg.HTTPTimeout},
	}
}

func (p *Publisher) Publish(topic, payload string) (int64, error) {
	body, _ := json.Marshal(map[string]string{"payload": payload})
	url := fmt.Sprintf("%s/publish?topic=%s", p.cfg.BrokerURL, topic)
	resp, err := p.client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("publish: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return 0, fmt.Errorf("publish: broker returned %d: %s", resp.StatusCode, string(b))
	}
	var result struct {
		ID int64 `json:"id"`
	}
	json.NewDecoder(resp.Body).Decode(&result)
	return result.ID, nil
}

type Subscriber struct {
	cfg     Config
	GroupID string
	client  *http.Client
}

func NewSubscriber(cfg Config, groupID string) *Subscriber {
	return &Subscriber{
		cfg:     cfg,
		GroupID: groupID,
		client:  &http.Client{Timeout: cfg.HTTPTimeout},
	}
}

func (s *Subscriber) reserve(topic string, count int) (fromOffset int64, reserved int, err error) {
	body, _ := json.Marshal(map[string]interface{}{
		"topic":    topic,
		"group_id": s.GroupID,
		"count":    count,
	})
	url := fmt.Sprintf("%s/reserve", s.cfg.QueueManagerURL)
	resp, err := s.client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return 0, 0, fmt.Errorf("reserve: %w", err)
	}
	defer resp.Body.Close()
	var result struct {
		FromOffset int64 `json:"from_offset"`
		Count      int   `json:"count"`
	}
	json.NewDecoder(resp.Body).Decode(&result)
	return result.FromOffset, result.Count, nil
}

func (s *Subscriber) returnUnused(topic string, unusedOffset int64) {
	body, _ := json.Marshal(map[string]interface{}{
		"topic":         topic,
		"group_id":      s.GroupID,
		"unused_offset": unusedOffset,
	})
	url := fmt.Sprintf("%s/return-unused", s.cfg.QueueManagerURL)
	s.client.Post(url, "application/json", bytes.NewReader(body))
}

func (s *Subscriber) FetchMessages(topic string, count int) ([]Message, error) {
	fromOffset, _, err := s.reserve(topic, count)
	if err != nil {
		return nil, err
	}

	url := fmt.Sprintf("%s/fetch?topic=%s&offset=%d&limit=%d",
		s.cfg.BrokerURL, topic, fromOffset, count)
	resp, err := s.client.Get(url)
	if err != nil {
		s.returnUnused(topic, fromOffset)
		return nil, fmt.Errorf("fetch: %w", err)
	}
	defer resp.Body.Close()

	var result struct {
		Messages []Message `json:"messages"`
		Count    int       `json:"count"`
	}
	json.NewDecoder(resp.Body).Decode(&result)

	actualEnd := fromOffset + int64(len(result.Messages))
	reservedEnd := fromOffset + int64(count)
	if actualEnd < reservedEnd {
		s.returnUnused(topic, actualEnd)
	}

	return result.Messages, nil
}

func (s *Subscriber) Ack(topic string, messageOffset int64) error {
	body, _ := json.Marshal(map[string]interface{}{
		"topic":    topic,
		"group_id": s.GroupID,
		"offset":   messageOffset,
	})
	url := fmt.Sprintf("%s/ack", s.cfg.QueueManagerURL)
	resp, err := s.client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("ack: %w", err)
	}
	resp.Body.Close()
	return nil
}

func (s *Subscriber) Poll(topic string, batchSize int, interval time.Duration, handler func([]Message) error) {
	for {
		msgs, err := s.FetchMessages(topic, batchSize)
		if err != nil {
			fmt.Printf("[subscriber/%s] fetch error: %v\n", s.GroupID, err)
			time.Sleep(interval)
			continue
		}
		if len(msgs) == 0 {
			time.Sleep(interval)
			continue
		}
		if err := handler(msgs); err != nil {
			fmt.Printf("[subscriber/%s] handler error: %v\n", s.GroupID, err)
		}
		time.Sleep(interval)
	}
}
