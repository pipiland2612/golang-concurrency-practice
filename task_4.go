package main

import (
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
	val int
	err error
}

func generateData(ch chan<- Result) {
	for i := 0; i < 10; i++ {
		ch <- Result{val: i}
	}
	close(ch)
}

func processData(in <-chan Result, out chan<- Result) {
	for res := range in {
		v := res.val
		if v == 0 {
			out <- Result{v, errors.New("error division by 0")}
		} else {
			out <- Result{v, nil}
		}
	}
	close(out)
}

func printData(in <-chan Result) {
	for v := range in {
		if v.err == nil {
			fmt.Printf("Data processed successfully: %v \n", v.val)
		} else {
			fmt.Printf("Data processed with error: %v \n", v.err)
		}
	}
}

func main() {
	stageOne := make(chan Result)
	stageTwo := make(chan Result)

	go generateData(stageOne)
	go processData(stageOne, stageTwo)

	printData(stageTwo)
}
