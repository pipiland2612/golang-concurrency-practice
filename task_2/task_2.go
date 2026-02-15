package main

import (
	"context"
	"fmt"
	"math/rand"
	"time"
)

const goroutines = 10

//Task 2: Launch 10 goroutines simulating API calls with random latency. Return the result of the first one; discard the others.

type result struct {
	value string
	err   error
}

func callApi(ctx context.Context, results chan<- result) {
	delay := time.Millisecond * time.Duration(rand.Intn(1000))

	select {
	case <-ctx.Done():
		results <- result{value: "", err: ctx.Err()}
	case <-time.After(delay):
		results <- result{value: "Get result from api with delay " + delay.String(), err: nil}
	}
}

func runTask2(ctx context.Context) (string, error) {
	ctx, cancel := context.WithCancel(context.Background())
	results := make(chan result)
	for i := 0; i < goroutines; i++ {
		go callApi(ctx, results)
	}

	ret := <-results
	cancel()
	fmt.Printf("result: %v\n", ret.value)

	return ret.value, ret.err
}
