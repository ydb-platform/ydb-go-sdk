package rawtopicwriter

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWriteResultGetAcksWrittenOffsetRange(t *testing.T) {
	written := func(seqNo, offset int64) WriteAck {
		return WriteAck{
			SeqNo: seqNo,
			MessageWriteStatus: MessageWriteStatus{
				Type:          WriteStatusTypeWritten,
				WrittenOffset: offset,
			},
		}
	}

	t.Run("OffsetsLessThanSeqNo", func(t *testing.T) {
		res := (&WriteResult{Acks: []WriteAck{
			written(1000, 5),
			written(1001, 6),
			written(1002, 7),
		}}).GetAcks()

		require.Equal(t, int64(1000), res.SeqNoMin)
		require.Equal(t, int64(1002), res.SeqNoMax)
		require.Equal(t, int64(5), res.WrittenOffsetMin)
		require.Equal(t, int64(7), res.WrittenOffsetMax)
	})

	t.Run("OffsetsGreaterThanSeqNo", func(t *testing.T) {
		res := (&WriteResult{Acks: []WriteAck{
			written(1, 100),
			written(2, 50),
		}}).GetAcks()

		require.Equal(t, int64(50), res.WrittenOffsetMin)
		require.Equal(t, int64(100), res.WrittenOffsetMax)
	})
}
