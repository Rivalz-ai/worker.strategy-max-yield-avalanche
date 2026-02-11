package queue

// default value
var (
	DefaultChannelCount = 0
	MinChannelCount     = 0
	MaxChannelCount     = 100

	DefaultLogSize = 5
	MinLogSize     = 1
	MaxLogSize     = 20

	DefaultWaitRetryMilliseconds = 1000
	MinWaitRetryMilliseconds     = 100
	MaxWaitRetryMilliseconds     = 10000

	DefaultConsumedLogExpiredTimeSeconds = 86400 * 14

	DefaultSelectorDelayEmptyQueueMilliseconds = 500
	MinSelectorDelayEmptyQueueMilliseconds     = 100
	MaxSelectorDelayEmptyQueueMilliseconds     = 10000

	DefaultTimeoutOldVersionToBeClearedSeconds = 300
	MinTimeoutOldVersionToBeClearedSeconds     = 120
	MaxTimeoutOldVersionToBeClearedSeconds     = 900

	DefaultTimeoutCurrVersionToBeClearedSeconds = 1200
	MinTimeoutCurVersionToBeClearedSeconds      = 300
	MaxTimeoutCurVersionToBeClearedSeconds      = 3600
)
