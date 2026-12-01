package broker

import (
	"errors"
	"sync"

	"github.com/shanhuayuna/go-web-stream/message"
	"github.com/shanhuayuna/go-web-stream/store"
)

type Topic struct {
	mu sync.RWMutex

	Name  string
	Store store.Store

	subs map[string]*Subscriber

	groupCursors map[string][]string
}

type TopicStats struct {
	Name            string `json:"name"`
	MessageCount    int    `json:"messageCount"`
	SubscriberCount int    `json:"subscriberCount"`
	LatestOffset    int64  `json:"latestOffset"`
}

func NewTopic(name string, store store.Store) *Topic {
	return &Topic{
		Name:         name,
		Store:        store,
		subs:         make(map[string]*Subscriber),
		groupCursors: make(map[string][]string),
	}
}

func (t *Topic) Stats() TopicStats {
	t.mu.RLock()
	defer t.mu.RUnlock()

	return TopicStats{
		Name:            t.Name,
		MessageCount:    t.Store.Len(),
		SubscriberCount: len(t.subs),
		LatestOffset:    t.Store.LatestOffset(),
	}
}

func (t *Topic) Subscribe(id, groupId, protocol string, fromOffset int64) (*Subscriber, error) {
	sub := NewSubscriber(id, groupId, protocol)

	if fromOffset >= 0 {
		history, err := t.Store.Since(fromOffset)
		if err != nil {
			return nil, errors.New("topic replay failed")
		}

		for _, msg := range history {
			select {
			case sub.Ch <- msg:
			default:
			}
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if groupId != "" {
		t.groupCursors[groupId] = append(t.groupCursors[groupId], id)
	}

	t.subs[id] = sub
	if groupId != "" {
		t.groupCursors[groupId] = append(t.groupCursors[groupId], id)
	}

	return sub, nil
}

func (t *Topic) Unsubscribe(subId string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	sub, existed := t.subs[subId]
	if !existed {
		return
	}

	if sub.GroupId != "" {
		cursors := t.groupCursors[sub.GroupId]
		updated := make([]string, 0, len(cursors))
		for _, id := range cursors {
			if id != subId {
				updated = append(updated, id)
			}
		}

		if len(updated) == 0 {
			delete(t.groupCursors, sub.GroupId)
		} else {
			t.groupCursors[sub.GroupId] = updated
		}
	}

	delete(t.subs, subId)
	close(sub.Ch)
}

func (t *Topic) sendToSubscriber(sub *Subscriber, msg message.Message) {
	select {
	case sub.Ch <- msg:
	default:
	}
}

func (t *Topic) Publish(msg message.Message) (int64, error) {
	// 持久化之后返回消息的offset
	offset, err := t.Store.Append(msg)
	if err != nil {
		return 0, errors.New("broker.topic.Topic.Publish")
	}

	msg.Offset = offset

	t.mu.RLock()
	defer t.mu.RUnlock()

	//哪些消费组已经处理过，避免遍历多个订阅者时，同一条消息对同一个组重复处理。
	servedGroup := make(map[string]bool)

	for _, sub := range t.subs {
		// 如果是普通订阅者
		if sub.GroupId == "" {
			t.sendToSubscriber(sub, msg)
			continue
		}

		// 如果是消费订阅者且所在组已经处理过了
		if servedGroup[sub.GroupId] {
			continue
		}

		// 如果是消费订阅者且所在组没有被处理过
		cursors := t.groupCursors[sub.GroupId]
		servedGroup[sub.GroupId] = true

		// 轮训
		t.groupCursors[sub.GroupId] = append(cursors[1:], cursors[0])
	}

	return offset, nil
}
