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

type result struct {
	value int
	err   error
}

func generateInputChan(n int) <-chan int {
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

func runTask1(ctx context.Context) (int, error) {
	curr := time.Now()

	var wg sync.WaitGroup

	inputChan := generateInputChan(N)
	resultChan := make(chan result)

	worker := func() {
		defer wg.Done()
		for {
			select {
			case input, ok := <-inputChan:
				if !ok {
					return
				}
				resultChan <- result{value: sq(input), err: nil}
			case <-ctx.Done():
				resultChan <- result{value: 0, err: ctx.Err()}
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
		if v.err != nil {
			return 0, v.err
		}
		total += v.value
	}
	fmt.Printf("total: %d\n", total)
	fmt.Printf("elapsed: %s\n", time.Since(curr))
	return total, nil
}
