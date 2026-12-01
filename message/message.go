package message

import "time"

type Message struct {
	Id        string    `json:"id"`
	Offset    int64     `json:"offset"`
	Topic     string    `json:"topic"`
	Payload   []byte    `json:"payload"`
	TimeStamp time.Time `json:"timestamp"`
}
