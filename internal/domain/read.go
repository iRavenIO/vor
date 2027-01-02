package domain

// Listed is a sender as a reader sees it: with the label that its owner gave it.
type Listed struct {
	Sender
	Label string
}

// Stream is what the index holds of one stream. The times are in microseconds, and 0 where no record says a time.
type Stream struct {
	Device, ID   string
	First, Last  int64
	Seq, Records int64
	State        string
}

// StreamHead is a stream with its head and its seals, as the index has them.
type StreamHead struct {
	Stream
	// Ended is the last of the first records that a tombstone ended, or 0. The records after it are there.
	Ended int64
	// EndedCause is why the last of them ended: request, retention or erasure.
	EndedCause string
	// Head is the hash of the record Seq, and Block the block that holds it.
	Head  string
	Block int64
	// Seals is how many seals are held, one for each segment. SealSeq and SealTs are the number and the time of the newest.
	Seals, SealSeq, SealTs int64
}

// Held is what the index holds of one record. The times are in microseconds.
type Held struct {
	Seq                   int64
	Hash16                [16]byte
	Ts, Received          int64
	Kind, Origin, Outcome string
	Block                 int64
}

// Stretch names the segment that holds the records from First to Last of a stream.
type Stretch struct {
	First, Last int64
	Object, Key string
	// Block is the block whose entry names the segment.
	Block int64
}

// Counts is what a sender has sent, as far as the index knows. Last is the time of the newest receipt in microseconds.
type Counts struct {
	Streams, Records, Last int64
}
