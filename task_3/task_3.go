package main

import (
	"context"
	"fmt"
	"time"
)

// Task: Create a function wrapper that blocks execution if the rate limit is exceeded, allowing for short "bursts" of traffic.

const numReqs = 30
const burstLimit = 3

func createRequest(n int) <-chan int {
	out := make(chan int)
	go func() {
		for i := 0; i < n; i++ {
			out <- i
		}
		close(out)
	}()

	return out
}

func burstLimiter(ctx context.Context) {
	reqsChan := createRequest(numReqs)
	ticker := time.NewTicker(time.Millisecond * 200)
	defer ticker.Stop()

	burstLimitChan := make(chan time.Time, burstLimit)
	for i := 0; i < burstLimit; i++ {
		burstLimitChan <- time.Now()
	}

	go func() {
		for {
			select {
			case i := <-ticker.C:
				burstLimitChan <- i
			case <-ctx.Done():
				return
			}
		}
	}()

	for i := 0; i < numReqs; i++ {
		<-burstLimitChan
		fmt.Printf("Processing request %v at time %v\n", <-reqsChan, time.Now().Local())
	}
}

func normalLimiter() {
	reqsChan := createRequest(numReqs)
	ticker := time.NewTicker(time.Millisecond * 200)
	defer ticker.Stop()

	for i := 0; i < numReqs; i++ {
		<-ticker.C
		fmt.Printf("Processing request %v at time %v\n", <-reqsChan, time.Now().Local())
	}
}

func main() {
	//ctx, cancel := context.WithCancel(context.Background())
	//defer cancel()
	//burstLimiter(ctx)
	normalLimiter()
}
