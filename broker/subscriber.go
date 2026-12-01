package broker

import "github.com/shanhuayuna/go-web-stream/message"

// Subscriber 订阅者
// 参数
//   - GroupId (string): GroupId为空表示该订阅为普通订阅者，否则为消费订阅者。
//
// Topic发布订阅时，消息会广播给每个普通订阅者，同时只会发送消息到一位消费订阅者，而非全部消费订阅者。
type Subscriber struct {
	Id       string
	GroupId  string
	Protocol string
	Ch       chan message.Message
}

func NewSubscriber(id, groupId, protocol string) *Subscriber {
	return &Subscriber{
		Id:       id,
		GroupId:  groupId,
		Protocol: protocol,
		Ch:       make(chan message.Message, 1e3),
	}
}
