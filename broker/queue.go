package broker

func (q *Queue) Enqueue(m *Message) {
	q.Messages <- m
}

func (q *Queue) Dequeue() *Message {
	msg := <-q.Messages
	return msg
}
