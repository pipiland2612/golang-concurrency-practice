package main

import (
	"context"
	"fmt"
	"math/rand"
	"time"
)

const goroutines = 3

//Task 2: Launch 3 goroutines simulating API calls with random latency. Return the result of the first one; discard the others.

func callApi(ctx context.Context, result chan<- string) {
	delay := time.Duration(rand.Intn(1000)) * time.Millisecond

	select {
	case <-ctx.Done():
		return
	case <-time.After(delay):
		result <- "done"
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan string)

	for i := 0; i < goroutines; i++ {
		go callApi(ctx, result)
	}

	ret := <-result
	cancel()

	fmt.Println(ret)
}
