package task_5

import (
	"fmt"
	"sync"
)

/*

Scenario: A chat server. One user sends a message, and it broadcasts to all active users.
Task: Implement a Pub/Sub struct where publishers send to a topic, and multiple subscribers receive.
Key Challenge: Handling "Slow Consumers."
If a subscriber is too slow and their channel fills up, drop the message for them (non-blocking send) rather than blocking the entire server.
Concept: Non-blocking channel operations (select with default), sync.RWMutex for subscriber lists.

*/

type Agent struct {
	mu   sync.Mutex
	subs map[string][]chan string
}

func (a *Agent) Subscribe(text string) chan string {
	a.mu.Lock()
	defer a.mu.Unlock()

	ch := make(chan string, 10)
	a.subs[text] = append(a.subs[text], ch)
	return ch
}

func (a *Agent) Publish(topic string, msg string) {
	a.mu.Lock()
	defer a.mu.Unlock()

	for _, ch := range a.subs[topic] {
		select {
		case ch <- msg:
		default:
			fmt.Printf("WARNING: Channel %v has been cancelled\n", ch)
		}
	}
}

func (a *Agent) Close() {
	a.mu.Lock()
	defer a.mu.Unlock()

	for _, ch := range a.subs {
		for _, c := range ch {
			close(c)
		}
	}
}

func NewAgent() *Agent {
	return &Agent{
		subs: make(map[string][]chan string),
	}
}

func runTask2() {
	agent := NewAgent()
	defer agent.Close()

	ch1 := agent.Subscribe("hello")
	ch2 := agent.Subscribe("hello")
	ch3 := agent.Subscribe("hello")

	for i := 0; i < 10; i++ {
		ch1 <- fmt.Sprintf("not %v", i)
	}

	go agent.Publish("hello", "hello world")

	for i := 0; i < 10; i++ {
		fmt.Println(<-ch1)
	}
	fmt.Println(<-ch2)
	fmt.Println(<-ch3)

}
