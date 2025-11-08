package broker

import (
	"maps"
	"sync"
	"time"

	"github.com/google/uuid"
)

type Broker struct {
	Queues map[string]*Queue
	Unack  map[string]*Message
	Mutex  sync.Mutex
}

func NewBroker() *Broker {
	b := &Broker{
		Queues: map[string]*Queue{},
		Mutex:  sync.Mutex{},
		Unack:  map[string]*Message{},
	}

	go func() {
		for {
			time.Sleep(5 * time.Second)
			b.retryUnack()
		}
	}()

	return b
}

func (b *Broker) AddQueue(queueName string) *Queue {
	b.Mutex.Lock()
	defer b.Mutex.Unlock()

	queue, ok := b.Queues[queueName]

	if !ok {
		queue = &Queue{
			ID:       uuid.NewString(),
			Messages: make(chan *Message, 100),
		}
		b.Queues[queueName] = queue
	}

	return queue
}

func (b *Broker) GetQueue(queueName string) *Queue {
	b.Mutex.Lock()
	defer b.Mutex.Unlock()

	if _, ok := b.Queues[queueName]; ok {
		return b.Queues[queueName]
	}

	return nil
}

func (b *Broker) Publish(queueName string, msg *Message) {
	queue := b.AddQueue(queueName)

	b.Mutex.Lock()
	defer b.Mutex.Unlock()
	queue.Enqueue(msg)
}

func (b *Broker) Consume(queueName string, handler func(*Message)) {
	queue := b.AddQueue(queueName)

	for msg := range queue.Messages {
		b.Mutex.Lock()
		b.Unack[msg.ID] = msg
		b.Mutex.Unlock()
		handler(msg)
	}
}

func (b *Broker) Ack(msgID string) {
	b.Mutex.Lock()
	defer b.Mutex.Unlock()

	delete(b.Unack, msgID)
}

func (b *Broker) retryUnack() {
	b.Mutex.Lock()
	unack := make(map[string]*Message, len(b.Unack))
	maps.Copy(unack, b.Unack)
	b.Mutex.Unlock()

	for id, msg := range unack {
		if msg.Retry == 0 {
			continue
		}
		if time.Since(msg.Timestamp) < (time.Duration(msg.RetryCount) * time.Duration(msg.RetryCount) * time.Second) {
			continue
		}
		if msg.RetryCount >= msg.Retry {
			b.Mutex.Lock()
			delete(b.Unack, id)
			b.Mutex.Unlock()

			continue
		}
		msg.RetryCount++
		msg.Timestamp = time.Now()

		b.Mutex.Lock()
		queue := b.Queues[msg.QueueName]
		if queue == nil {
			queue = b.AddQueue(msg.QueueName)
		}
		delete(b.Unack, id)
		b.Mutex.Unlock()

		queue.Enqueue(msg)
	}
}
