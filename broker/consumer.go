package broker

import "sync"

type ConsumerGroupRegistry struct {
	mu     sync.Mutex
	groups map[string]map[string]int64
}

//	registry := map[string]map[string]int64{
//		"orders": {
//			"billing": 42,
//			"analytics": 18,
//		},
//		"events": {
//			"notifications": 7,
//		},
//	}

func NewConsumerGroupRegistry() *ConsumerGroupRegistry {
	return &ConsumerGroupRegistry{
		groups: make(map[string]map[string]int64),
	}
}

func (r *ConsumerGroupRegistry) CommitedOffset(topic, groupId string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	if offset, ok := r.groups[topic][groupId]; ok {
		return offset
	}

	return -1
}

// Commit 提交消费者的消费进度
func (r *ConsumerGroupRegistry) Commit(topic, groupId string, offset int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, existed := r.groups[topic]; !existed {
		r.groups[topic] = make(map[string]int64)
	}

	if offset > r.groups[topic][groupId] {
		r.groups[topic][groupId] = offset
	}
}

func (r *ConsumerGroupRegistry) PurgeTopic(topic string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.groups, topic)
}
