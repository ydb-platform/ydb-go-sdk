//go:build !go1.25

package topicreaderinternal

import "testing"

func TestReaderCloseWaitsForLateReplacementStream(t *testing.T) {
	testReaderCloseWaitsForLateReplacementStream(t)
}
