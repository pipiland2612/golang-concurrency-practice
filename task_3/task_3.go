package main

import (
	"context"
	"fmt"
	"time"
)

// Task: Create a function wrapper that blocks execution if the rate limit is exceeded, allowing for short "bursts" of traffic.

const numReqs = 30
const burstLimit = 3

func createRequestChan(n int) chan<- int {
	out := make(chan int)
	go func() {
		defer close(out)
		for i := 0; i < n; i++ {
			out <- i
		}
	}()
	return out
}

func burstLimiter(ctx context.Context, requestChan <-chan int) {
	ticker := time.NewTicker(time.Millisecond * 2)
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

	for i := range requestChan {
		select {
		case <-burstLimitChan:
			fmt.Printf("Request %v handled successfully at time %v \n", i, time.Now().String())
		case <-ctx.Done():
			fmt.Printf("Got Error: %v\n", ctx.Err())
			return
		}
	}

}

func limiter(ctx context.Context, requestChan <-chan int) {
	ticker := time.NewTicker(time.Millisecond * 200)
	defer ticker.Stop()

	for i := range requestChan {
		select {
		case <-ticker.C:
			fmt.Printf("Request %v handled successfully at time %v \n", i, time.Now().String())
		case <-ctx.Done():
			fmt.Printf("Got Error: %v\n", ctx.Err())
			return
		}
	}
}

func main() {
	//ctx, cancel := context.WithCancel(context.Background())
	//defer cancel()
	//burstLimiter(ctx)
	//normalLimiter()
}
