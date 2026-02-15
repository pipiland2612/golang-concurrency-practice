package task_1

import (
	"context"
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
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
	defer cancel()
	gotValue, err := runTask1(ctx)
	require.NoError(t, err)

	v := expectedValue()
	require.Equal(t, v, gotValue, "Expected", v, "got", gotValue)
}

func TestTaskOneHasIncorrectResult(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*1)
	defer cancel()
	gotValue, err := runTask1(ctx)
	require.Error(t, err)

	v := expectedValue()
	require.Less(t, gotValue, v, "Expected ", gotValue, "less than ", v)
}
