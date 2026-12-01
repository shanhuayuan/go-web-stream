package store

import "github.com/shanhuayuna/go-web-stream/message"

type Store interface {
	Append(msg message.Message) (offset int64, err error)
	Since(fromOffset int64) ([]message.Message, error)
	LatestOffset() int64
	Len() int
	Close() error
}
