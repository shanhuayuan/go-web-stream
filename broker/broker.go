package broker

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/shanhuayuna/go-web-stream/message"
	"github.com/shanhuayuna/go-web-stream/store"
)

type StoreFactory func(topicName string) (store.Store, error)

type Broker struct {
	mu           sync.RWMutex
	topics       map[string]*Topic
	groups       *ConsumerGroupRegistry
	storeFactory StoreFactory
}

func NewBroker(storeFactory StoreFactory) *Broker {
	if storeFactory == nil {
		panic("broker.broker.NewBroker")
	}

	return &Broker{
		topics:       make(map[string]*Topic),
		groups:       NewConsumerGroupRegistry(),
		storeFactory: storeFactory,
	}
}

func (b *Broker) CreateTopic(name string) error {
	if name == "" {
		return errors.New("broker.broker.CreateTopic:invalid topic name due to name is empty")
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if _, existed := b.topics[name]; existed {
		return errors.New("broker.broker.CreateTopic:topic is already exists")
	}

	s, err := b.storeFactory(name)
	if err != nil {
		return errors.New("broker.broker.CreateTopic:failed to create store")
	}

	b.topics[name] = NewTopic(name, s)
	return nil
}

func (b *Broker) DeleteTopic(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	topic, existed := b.topics[name]
	if !existed {
		return errors.New("broker.broker.DeleteTopic:topic not found")
	}

	//
	topic.mu.RLock()
	ids := make([]string, 0, len(topic.subs))
	for id := range topic.subs {
		ids = append(ids, id)
	}
	topic.mu.RUnlock()

	for _, id := range ids {
		topic.Unsubscribe(id)
	}

	if err := topic.Store.Close(); err != nil {
		return errors.New("broker.broker.DeleteTopic:failed to close store")
	}

	b.groups.PurgeTopic(name)
	delete(b.topics, name)
	return nil
}

func (b *Broker) GetTopic(name string) (*Topic, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	topic, existed := b.topics[name]
	return topic, existed
}

func (b *Broker) ListTopics() []TopicStats {
	b.mu.RLock()
	defer b.mu.RUnlock()

	stats := make([]TopicStats, 0, len(b.topics))
	for _, t := range b.topics {
		stats = append(stats, t.Stats())
	}

	return stats
}

func (b *Broker) Publish(topicName string, payload []byte) (int64, error) {
	topic, existed := b.topics[topicName]
	if !existed {
		return 0, errors.New("broker.broker.Publish:topic not found")
	}

	msg := message.Message{
		Topic:     topicName,
		Payload:   payload,
		TimeStamp: time.Now().UTC(),
	}

	offset, err := topic.Publish(msg)
	if err != nil {
		return 0, err
	}

	return offset, nil
}

func (b *Broker) Subscribe(topicName, subscriberId, groupId, protocol string, fromOffset int64) (*Subscriber, error) {
	topic, existed := b.GetTopic(topicName)
	if !existed {
		return nil, errors.New("broker.broker.Subscribe:topic not found")
	}

	if groupId != "" && fromOffset < 0 {
		committed := b.groups.CommitedOffset(topicName, groupId)
		if committed >= 0 {
			fromOffset = committed + 1
		}
	}

	return topic.Subscribe(subscriberId, groupId, protocol, fromOffset)
}

func (b *Broker) CommitOffset(topicName, groupId string, offset int64) {
	if groupId == "" {
		return
	}

	b.groups.Commit(topicName, groupId, offset)
}

func (b *Broker) Unsubscribe(topicName, subscriberId string) {
	topic, ok := b.GetTopic(topicName)
	if !ok {
		return
	}

	topic.Unsubscribe(subscriberId)
}

func (b *Broker) Shutdown() {
	b.mu.Lock()
	defer b.mu.Unlock()

	for name, topic := range b.topics {
		if err := topic.Store.Close(); err != nil {
			fmt.Printf("broker.broker.Shutdown: shutdown close store for %q", name)
		}
	}
}
