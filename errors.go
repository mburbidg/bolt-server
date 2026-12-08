package bolt

import (
	"fmt"
)

// Standard Neo4j/Bolt classification error codes.
const (
	CodeUnauthorized        = "Neo.ClientError.Security.Unauthorized"
	CodeAuthenticationError = "Neo.ClientError.Security.AuthenticationFailed"
	CodeAuthorizationError  = "Neo.ClientError.Security.AuthorizationFailed"
	CodeSyntaxError         = "Neo.ClientError.Statement.SyntaxError"
	CodeSemanticError       = "Neo.ClientError.Statement.SemanticError"
	CodeProtocolError       = "Neo.ClientError.Request.Invalid"
	CodeInvalidFormat       = "Neo.ClientError.Request.InvalidFormat"
	CodeTransactionError    = "Neo.ClientError.Transaction.TransactionNotFound"
	CodeGeneralDatabaseErr  = "Neo.DatabaseError.General.UnknownError"
	CodeTransientError      = "Neo.TransientError.General.DatabaseUnavailable"
)

// BoltError represents a Bolt error with a Neo4j status code and error message.
type BoltError struct {
	Code    string
	Message string
}

func (e *BoltError) Error() string {
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

func NewBoltError(code, message string) *BoltError {
	return &BoltError{
		Code:    code,
		Message: message,
	}
}

func NewProtocolError(message string) *BoltError {
	return NewBoltError(CodeProtocolError, message)
}

func NewAuthenticationError(message string) *BoltError {
	return NewBoltError(CodeAuthenticationError, message)
}

func NewSyntaxError(message string) *BoltError {
	return NewBoltError(CodeSyntaxError, message)
}

func NewDatabaseError(message string) *BoltError {
	return NewBoltError(CodeGeneralDatabaseErr, message)
}
