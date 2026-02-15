package task_1

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func expectedValue() int {
	v := 0

	for i := 0; i < N; i++ {
		sqr := i * i
		v += sqr
	}
	return v
}

func TestTaskOneHasCorrectResult(t *testing.T) {
	gotValue := runTask1(time.Second * 3)
	v := expectedValue()
	require.Equal(t, v, gotValue, "Expected", v, "got", gotValue)
}

func TestTaskOneHasIncorrectResult(t *testing.T) {
	gotValue := runTask1(time.Second * 1)
	v := expectedValue()

	require.Less(t, gotValue, v, "Expected ", gotValue, "less than ", v)
}
