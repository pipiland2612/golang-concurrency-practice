package main

import (
	"context"
	"fmt"
	"time"
)

// Task: Create a function wrapper that blocks execution if the rate limit is exceeded, allowing for short "bursts" of traffic.

const reqs = 10

func createRequests(n int) <-chan int {
	request := make(chan int, 10)
	for i := 0; i < n; i++ {
		request <- i
	}
	close(request)
	return request
}

func burstyLimiter(ctx context.Context) {
	requestChan := createRequests(reqs)

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	limiter := make(chan time.Time, 3)
	for i := 0; i < 3; i++ {
		limiter <- time.Now()
	}

	go func() {
		for {
			select {
			case i := <-ticker.C:
				limiter <- i
			case <-ctx.Done():
				return
			}
		}
	}()

	for i := 0; i < reqs; i++ {
		<-limiter
		fmt.Printf("Processing request %v at time %v\n", <-requestChan, time.Now().Local())
	}
}

func normalLimiter() {
	requestChan := createRequests(reqs)

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for i := 0; i < reqs; i++ {
		<-ticker.C
		fmt.Printf("Processing request %v at time %v\n", <-requestChan, time.Now().Local())
	}
}

func main() {
	//ctx, cancel := context.WithCancel(context.Background())
	//defer cancel()

	normalLimiter()
}
