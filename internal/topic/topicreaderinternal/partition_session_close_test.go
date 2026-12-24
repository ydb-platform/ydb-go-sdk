//go:build go1.25

package topicreaderinternal

import (
	"testing"
	"testing/synctest"
)

func TestReaderCloseWaitsForLateReplacementStream(t *testing.T) {
	synctest.Test(t, testReaderCloseWaitsForLateReplacementStream)
}
