package main

import (
	"context"
	"fmt"
	"math/rand"
	"time"
)

const goroutines = 10

//Task 2: Launch 10 goroutines simulating API calls with random latency. Return the result of the first one; discard the others.

func doWork(ctx context.Context, resultChan chan<- string) {
	delay := time.Duration(rand.Intn(1000)) * time.Millisecond
	fmt.Printf("running in time %v \n", delay)

	select {
	case <-time.After(delay):
		resultChan <- fmt.Sprintf("Successfully finished the task in time: %v", delay)
	case <-ctx.Done():
		return
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	resultChan := make(chan string)

	for i := 0; i < goroutines; i++ {
		go doWork(ctx, resultChan)
	}

	ret := <-resultChan
	cancel()

	fmt.Println(ret)
}
