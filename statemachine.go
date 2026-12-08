package bolt

// State represents the Bolt connection state machine state.
type State int

const (
	// StateConnected is the initial state immediately after handshake completion.
	StateConnected State = iota

	// StateAuthentication is entered when HELLO is processed without auth (Bolt 5.1+), awaiting LOGON.
	StateAuthentication

	// StateReady is the normal ready state for executing auto-commit queries or beginning transactions.
	StateReady

	// StateStreaming is the state when an auto-commit query has been run and results are available for PULL/DISCARD.
	StateStreaming

	// StateTxReady is when an explicit transaction is open and ready for queries.
	StateTxReady

	// StateTxStreaming is when a query inside an explicit transaction is streaming results.
	StateTxStreaming

	// StateFailed is entered when an error occurs, causing subsequent pipelined requests (except RESET) to return IGNORED.
	StateFailed

	// StateDefunct is the terminal state before connection closure.
	StateDefunct
)

func (s State) String() string {
	switch s {
	case StateConnected:
		return "CONNECTED"
	case StateAuthentication:
		return "AUTHENTICATION"
	case StateReady:
		return "READY"
	case StateStreaming:
		return "STREAMING"
	case StateTxReady:
		return "TX_READY"
	case StateTxStreaming:
		return "TX_STREAMING"
	case StateFailed:
		return "FAILED"
	case StateDefunct:
		return "DEFUNCT"
	default:
		return "UNKNOWN"
	}
}
