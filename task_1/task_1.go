package task_1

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

func sq(v int) int {
	time.Sleep(100 * time.Millisecond)
	return v * v
}

func runTask1(timeout time.Duration) int {
	curr := time.Now()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var wg sync.WaitGroup

	inputChan := gen(N)
	resultChan := make(chan int)

	worker := func() {
		defer wg.Done()
		for {
			select {
			case input, ok := <-inputChan:
				if !ok {
					return
				}
				resultChan <- sq(input)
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
		close(resultChan)
	}()

	total := 0
	for v := range resultChan {
		total += v
	}
	fmt.Printf("total: %d\n", total)
	fmt.Printf("elapsed: %s\n", time.Since(curr))
	return total
}
