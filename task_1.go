package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

const N = 100
const workers = 5

// Task 1: Implement a worker pool that processes a stream of jobs.

func gen(n int) <-chan int {
	out := make(chan int)
	go func() {
		for i := 0; i < n; i++ {
			out <- i
		}
		close(out)
	}()
	return out
}

func sq(n int) int {
	time.Sleep(time.Millisecond * 100)
	return n * n
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*1)
	defer cancel()

	var wg sync.WaitGroup
	inputStream := gen(N)

	resultStream := make(chan int)
	worker := func() {
		defer wg.Done()
		for {
			select {
			case input, ok := <-inputStream:
				if !ok {
					return
				}
				resultStream <- sq(input)
			case <-ctx.Done():
				return
			}
		}
	}

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go worker()
	}

	go func() {
		wg.Wait()
		close(resultStream)
	}()

	total := 0
	for v := range resultStream {
		total += v
	}

	fmt.Printf("Result: %v\n", total)
}
