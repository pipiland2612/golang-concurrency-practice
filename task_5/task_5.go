package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

/*

Scenario: A chat server. One user sends a message, and it broadcasts to all active users.
Task: Implement a Pub/Sub struct where publishers send to a topic, and multiple subscribers receive.
Key Challenge: Handling "Slow Consumers."
If a subscriber is too slow and their channel fills up, drop the message for them (non-blocking send) rather than blocking the entire server.
Concept: Non-blocking channel operations (select with default), sync.RWMutex for subscriber lists.

*/

type Agent struct {
	mu   sync.RWMutex
	subs map[string][]chan<- string
}

func NewAgent() *Agent {
	return &Agent{
		subs: make(map[string][]chan<- string),
	}
}

func (a *Agent) Subscribe(topic string, channelSize int) chan string {
	a.mu.Lock()
	defer a.mu.Unlock()

	ch := make(chan string, channelSize)
	a.subs[topic] = append(a.subs[topic], ch)
	return ch
}

func (a *Agent) Publish(ctx context.Context, topic string, msg string) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	for id, ch := range a.subs[topic] {
		select {
		case ch <- msg:
		case <-ctx.Done():
			return
		default:
			fmt.Printf("dropped message '%v' for user %v \n", msg, id)
		}
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	agent := NewAgent()
	fastChan := agent.Subscribe("world", 10)
	slowChan := agent.Subscribe("world", 1)

	go func() {
		for i := 0; i < 5; i++ {
			agent.Publish(ctx, "world", fmt.Sprintf("Message number %v", i))
		}
	}()

	time.Sleep(1 * time.Second)

	fmt.Println("\n--- FastUser Inbox ---")
	for len(fastChan) > 0 {
		fmt.Println(<-fastChan)
	}

	fmt.Println("\n--- SlowUser Inbox ---")
	for len(slowChan) > 0 {
		fmt.Println(<-slowChan)
	}
}
