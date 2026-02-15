package main

import (
	"context"
	"errors"
	"fmt"
)

/*

Scenario: An image processing pipeline: Load -> Resize -> Save.
Task: Build a 3-stage pipeline where data flows from one stage to the next.
Key Challenge: If the "Resize" stage fails for one image, the error must propagate, and that specific image should be dropped without crashing the pipeline for other images.
Concept: Unidirectional channels, error handling structs, closing channels correctly.


We could reduce this problem to another same problem but requires less struct initiation and thus less complex:

The Reduced Scenario: The "Divider" PipelineInstead of an image processing pipeline, imagine a Math Pipeline:
Stage 1 (Generator): Sends a stream of integers (e.g., $10, 5, 0, 2$).
Stage 2 (The Divider): Divides a constant (like $100$) by the incoming integer.
Stage 3 (Printer): Prints the result.
The Twist: If Stage 2 receives a 0, it will trigger a "Division by Zero" error. You must catch that error, skip that specific calculation, and keep the pipeline running for the next number.
*/

type Result struct {
	value int
	err   error
}

func generateData(ch chan<- Result) {
	defer close(ch)
	for i := 0; i < 10; i++ {
		ch <- Result{i, nil}
	}
}

func processData(ctx context.Context, in <-chan Result, out chan<- Result) {
	defer close(out)
	for {
		select {
		case <-ctx.Done():
			return
		case i, ok := <-in:
			if !ok {
				out <- Result{0, ctx.Err()}
				return
			}

			if i.value == 0 {
				out <- Result{0, errors.New("can not divide by zero")}
				continue
			}
			out <- Result{i.value / 2, nil}
		}
	}

}

func printData(in <-chan Result) {
	for r := range in {
		if r.err != nil {
			fmt.Printf("Error: %v \n", r.err)
		} else {
			fmt.Printf("Result: %v \n", r.value)
		}
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	inChan := make(chan Result)
	outChan := make(chan Result)

	go generateData(inChan)
	go processData(ctx, inChan, outChan)
	printData(outChan)
}
