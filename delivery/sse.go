package delivery

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/shanhuayuna/go-web-stream/broker"
)

type SSEEvent struct {
	Id        string    `json:"id"`
	Offset    int64     `json:"offset"`
	Topic     string    `json:"topic"`
	Payload   []byte    `json:"payload"`
	TimeStamp time.Time `json:"timeStamp"`
}

func ServeSSE(w http.ResponseWriter, r *http.Request, b *broker.Broker, topicName, subscriberId, groupId string, fromOffset int64) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	if fromOffset < 0 {
		if lastId := r.Header.Get("Last-Event-Id"); lastId != "" {
			if offset, err := strconv.ParseInt(lastId, 10, 64); err != nil {
				fromOffset = offset + 1
			}
		}
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	sub, err := b.Subscribe(topicName, subscriberId, groupId, TypeProtocolSSE, fromOffset)
	if err != nil {
		http.Error(w, "", http.StatusBadRequest)
		return
	}

	defer b.Unsubscribe(topicName, subscriberId)

	fmt.Fprintf(w, ": connected to topic %s\n\n", topicName)

	for {
		select {
		case msg, open := <-sub.Ch:
			if !open {
				fmt.Fprintf(w, ": topic closed\n\n")
				flusher.Flush()
				return
			}

			event := SSEEvent{
				Id:        fmt.Sprintf("%d", msg.Offset),
				Offset:    msg.Offset,
				Topic:     msg.Topic,
				Payload:   msg.Payload,
				TimeStamp: msg.TimeStamp,
			}

			data, err := json.Marshal(event)
			if err != nil {
				fmt.Printf("sse: failed to marshal message at offset %d: %v\n", msg.Offset, err)
				continue
			}

			fmt.Fprintf(w, "id: %d\ndata: %s\n\n", msg.Offset, data)
			flusher.Flush()

			b.CommitOffset(topicName, groupId, msg.Offset)
		case <-r.Context().Done():
			return
		}

	}
}
