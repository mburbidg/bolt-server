package messages

import (
	"errors"
	"fmt"

	"github.com/mburbidg/bolt-server/packstream"
	"github.com/mburbidg/bolt-server/types"
)

// Message Tags
const (
	TagHello     byte = 0x01
	TagGoodbye   byte = 0x02
	TagReset     byte = 0x0F
	TagRun       byte = 0x10
	TagBegin     byte = 0x11
	TagCommit    byte = 0x12
	TagRollback  byte = 0x13
	TagDiscard   byte = 0x2F
	TagPull      byte = 0x3F
	TagTelemetry byte = 0x54
	TagRoute     byte = 0x66
	TagLogon     byte = 0x6A
	TagLogoff    byte = 0x6B

	TagSuccess byte = 0x70
	TagRecord  byte = 0x71
	TagIgnored byte = 0x7E
	TagFailure byte = 0x7F
)

// Message is the common interface for all Bolt messages.
type Message interface {
	Tag() byte
	ToStructure() packstream.Structure
}

// ======================== Client Request Messages ========================

// HelloMessage represents a HELLO request.
type HelloMessage struct {
	Extra map[string]any
}

func (m HelloMessage) Tag() byte { return TagHello }
func (m HelloMessage) ToStructure() packstream.Structure {
	extra := m.Extra
	if extra == nil {
		extra = make(map[string]any)
	}
	return packstream.Structure{Tag: TagHello, Fields: []any{extra}}
}

// LogonMessage represents a LOGON request.
type LogonMessage struct {
	Auth map[string]any
}

func (m LogonMessage) Tag() byte { return TagLogon }
func (m LogonMessage) ToStructure() packstream.Structure {
	auth := m.Auth
	if auth == nil {
		auth = make(map[string]any)
	}
	return packstream.Structure{Tag: TagLogon, Fields: []any{auth}}
}

// LogoffMessage represents a LOGOFF request.
type LogoffMessage struct{}

func (m LogoffMessage) Tag() byte { return TagLogoff }
func (m LogoffMessage) ToStructure() packstream.Structure {
	return packstream.Structure{Tag: TagLogoff, Fields: []any{}}
}

// GoodbyeMessage represents a GOODBYE request.
type GoodbyeMessage struct{}

func (m GoodbyeMessage) Tag() byte { return TagGoodbye }
func (m GoodbyeMessage) ToStructure() packstream.Structure {
	return packstream.Structure{Tag: TagGoodbye, Fields: []any{}}
}

// ResetMessage represents a RESET request.
type ResetMessage struct{}

func (m ResetMessage) Tag() byte { return TagReset }
func (m ResetMessage) ToStructure() packstream.Structure {
	return packstream.Structure{Tag: TagReset, Fields: []any{}}
}

// RunMessage represents a RUN request.
type RunMessage struct {
	Query      string
	Parameters map[string]any
	Extra      map[string]any
}

func (m RunMessage) Tag() byte { return TagRun }
func (m RunMessage) ToStructure() packstream.Structure {
	params := m.Parameters
	if params == nil {
		params = make(map[string]any)
	}
	extra := m.Extra
	if extra == nil {
		extra = make(map[string]any)
	}
	return packstream.Structure{
		Tag:    TagRun,
		Fields: []any{m.Query, params, extra},
	}
}

// PullMessage represents a PULL request.
type PullMessage struct {
	Extra map[string]any
}

func (m PullMessage) Tag() byte { return TagPull }
func (m PullMessage) ToStructure() packstream.Structure {
	extra := m.Extra
	if extra == nil {
		extra = make(map[string]any)
	}
	return packstream.Structure{Tag: TagPull, Fields: []any{extra}}
}

// N returns the batch size 'n' requested in PULL, or -1 (pull all) by default.
func (m PullMessage) N() int64 {
	if nVal, ok := m.Extra["n"]; ok {
		if n, ok := nVal.(int64); ok {
			return n
		}
	}
	return -1
}

// QID returns query ID 'qid' requested in PULL, or -1 if omitted.
func (m PullMessage) QID() int64 {
	if qidVal, ok := m.Extra["qid"]; ok {
		if qid, ok := qidVal.(int64); ok {
			return qid
		}
	}
	return -1
}

// DiscardMessage represents a DISCARD request.
type DiscardMessage struct {
	Extra map[string]any
}

func (m DiscardMessage) Tag() byte { return TagDiscard }
func (m DiscardMessage) ToStructure() packstream.Structure {
	extra := m.Extra
	if extra == nil {
		extra = make(map[string]any)
	}
	return packstream.Structure{Tag: TagDiscard, Fields: []any{extra}}
}

func (m DiscardMessage) N() int64 {
	if nVal, ok := m.Extra["n"]; ok {
		if n, ok := nVal.(int64); ok {
			return n
		}
	}
	return -1
}

func (m DiscardMessage) QID() int64 {
	if qidVal, ok := m.Extra["qid"]; ok {
		if qid, ok := qidVal.(int64); ok {
			return qid
		}
	}
	return -1
}

// BeginMessage represents a BEGIN request.
type BeginMessage struct {
	Extra map[string]any
}

func (m BeginMessage) Tag() byte { return TagBegin }
func (m BeginMessage) ToStructure() packstream.Structure {
	extra := m.Extra
	if extra == nil {
		extra = make(map[string]any)
	}
	return packstream.Structure{Tag: TagBegin, Fields: []any{extra}}
}

// CommitMessage represents a COMMIT request.
type CommitMessage struct{}

func (m CommitMessage) Tag() byte { return TagCommit }
func (m CommitMessage) ToStructure() packstream.Structure {
	return packstream.Structure{Tag: TagCommit, Fields: []any{}}
}

// RollbackMessage represents a ROLLBACK request.
type RollbackMessage struct{}

func (m RollbackMessage) Tag() byte { return TagRollback }
func (m RollbackMessage) ToStructure() packstream.Structure {
	return packstream.Structure{Tag: TagRollback, Fields: []any{}}
}

// RouteMessage represents a ROUTE request.
type RouteMessage struct {
	Context   map[string]any
	Bookmarks []any
	Extra     map[string]any
}

func (m RouteMessage) Tag() byte { return TagRoute }
func (m RouteMessage) ToStructure() packstream.Structure {
	ctx := m.Context
	if ctx == nil {
		ctx = make(map[string]any)
	}
	bms := m.Bookmarks
	if bms == nil {
		bms = []any{}
	}
	extra := m.Extra
	if extra == nil {
		extra = make(map[string]any)
	}
	return packstream.Structure{Tag: TagRoute, Fields: []any{ctx, bms, extra}}
}

// TelemetryMessage represents a TELEMETRY request.
type TelemetryMessage struct {
	API int64
}

func (m TelemetryMessage) Tag() byte { return TagTelemetry }
func (m TelemetryMessage) ToStructure() packstream.Structure {
	return packstream.Structure{Tag: TagTelemetry, Fields: []any{m.API}}
}

// ======================== Server Response Messages ========================

// SuccessMessage represents a SUCCESS response.
type SuccessMessage struct {
	Metadata map[string]any
}

func (m SuccessMessage) Tag() byte { return TagSuccess }
func (m SuccessMessage) ToStructure() packstream.Structure {
	meta := m.Metadata
	if meta == nil {
		meta = make(map[string]any)
	}
	return packstream.Structure{Tag: TagSuccess, Fields: []any{meta}}
}

// RecordMessage represents a RECORD response containing row fields.
type RecordMessage struct {
	Fields []any
}

func (m RecordMessage) Tag() byte { return TagRecord }
func (m RecordMessage) ToStructure() packstream.Structure {
	packedFields := make([]any, len(m.Fields))
	for i, f := range m.Fields {
		p, _ := types.PackValue(f)
		packedFields[i] = p
	}
	return packstream.Structure{Tag: TagRecord, Fields: []any{packedFields}}
}

// FailureMessage represents a FAILURE response.
type FailureMessage struct {
	Metadata map[string]any
}

func NewFailureMessage(code, message string) FailureMessage {
	return FailureMessage{
		Metadata: map[string]any{
			"code":    code,
			"message": message,
		},
	}
}

func (m FailureMessage) Tag() byte { return TagFailure }
func (m FailureMessage) Code() string {
	if s, ok := m.Metadata["code"].(string); ok {
		return s
	}
	return ""
}
func (m FailureMessage) Message() string {
	if s, ok := m.Metadata["message"].(string); ok {
		return s
	}
	return ""
}
func (m FailureMessage) ToStructure() packstream.Structure {
	meta := m.Metadata
	if meta == nil {
		meta = make(map[string]any)
	}
	return packstream.Structure{Tag: TagFailure, Fields: []any{meta}}
}

// IgnoredMessage represents an IGNORED response.
type IgnoredMessage struct {
	Metadata map[string]any
}

func (m IgnoredMessage) Tag() byte { return TagIgnored }
func (m IgnoredMessage) ToStructure() packstream.Structure {
	meta := m.Metadata
	if meta == nil {
		meta = make(map[string]any)
	}
	return packstream.Structure{Tag: TagIgnored, Fields: []any{meta}}
}

// DecodeMessage parses a PackStream structure into the corresponding Message.
func DecodeMessage(st packstream.Structure) (Message, error) {
	switch st.Tag {
	case TagHello:
		var extra map[string]any
		if len(st.Fields) > 0 {
			extra, _ = st.Fields[0].(map[string]any)
		}
		return HelloMessage{Extra: extra}, nil

	case TagLogon:
		var auth map[string]any
		if len(st.Fields) > 0 {
			auth, _ = st.Fields[0].(map[string]any)
		}
		return LogonMessage{Auth: auth}, nil

	case TagLogoff:
		return LogoffMessage{}, nil

	case TagGoodbye:
		return GoodbyeMessage{}, nil

	case TagReset:
		return ResetMessage{}, nil

	case TagRun:
		if len(st.Fields) < 1 {
			return nil, errors.New("malformed RUN message: missing query")
		}
		query, _ := st.Fields[0].(string)
		var params map[string]any
		if len(st.Fields) > 1 {
			params, _ = st.Fields[1].(map[string]any)
		}
		var extra map[string]any
		if len(st.Fields) > 2 {
			extra, _ = st.Fields[2].(map[string]any)
		}
		return RunMessage{
			Query:      query,
			Parameters: params,
			Extra:      extra,
		}, nil

	case TagPull:
		var extra map[string]any
		if len(st.Fields) > 0 {
			extra, _ = st.Fields[0].(map[string]any)
		}
		return PullMessage{Extra: extra}, nil

	case TagDiscard:
		var extra map[string]any
		if len(st.Fields) > 0 {
			extra, _ = st.Fields[0].(map[string]any)
		}
		return DiscardMessage{Extra: extra}, nil

	case TagBegin:
		var extra map[string]any
		if len(st.Fields) > 0 {
			extra, _ = st.Fields[0].(map[string]any)
		}
		return BeginMessage{Extra: extra}, nil

	case TagCommit:
		return CommitMessage{}, nil

	case TagRollback:
		return RollbackMessage{}, nil

	case TagRoute:
		var ctx map[string]any
		var bms []any
		var extra map[string]any
		if len(st.Fields) > 0 {
			ctx, _ = st.Fields[0].(map[string]any)
		}
		if len(st.Fields) > 1 {
			bms, _ = st.Fields[1].([]any)
		}
		if len(st.Fields) > 2 {
			if m, ok := st.Fields[2].(map[string]any); ok {
				extra = m
			} else if s, ok := st.Fields[2].(string); ok {
				extra = map[string]any{"db": s}
			}
		}
		return RouteMessage{Context: ctx, Bookmarks: bms, Extra: extra}, nil

	case TagTelemetry:
		var api int64
		if len(st.Fields) > 0 {
			api, _ = st.Fields[0].(int64)
		}
		return TelemetryMessage{API: api}, nil

	case TagSuccess:
		var meta map[string]any
		if len(st.Fields) > 0 {
			meta, _ = st.Fields[0].(map[string]any)
		}
		return SuccessMessage{Metadata: meta}, nil

	case TagRecord:
		var fields []any
		if len(st.Fields) > 0 {
			fields, _ = st.Fields[0].([]any)
		}
		return RecordMessage{Fields: fields}, nil

	case TagFailure:
		var meta map[string]any
		if len(st.Fields) > 0 {
			meta, _ = st.Fields[0].(map[string]any)
		}
		return FailureMessage{Metadata: meta}, nil

	case TagIgnored:
		var meta map[string]any
		if len(st.Fields) > 0 {
			meta, _ = st.Fields[0].(map[string]any)
		}
		return IgnoredMessage{Metadata: meta}, nil

	default:
		return nil, fmt.Errorf("unknown message tag: 0x%02X", st.Tag)
	}
}
