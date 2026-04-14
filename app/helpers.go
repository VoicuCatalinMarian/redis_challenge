package main

import (
    "fmt"
    "strings"
    "strconv"
    "sync"
)

func ToBulkString(s string) string {
    return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s)
}

func ToInteger(n int) string {
    return fmt.Sprintf(":%d\r\n", n)
}

func ToArray(input any) string {
    var elements []any

    switch v := input.(type) {
    case []any:
        elements = v
    case []string:
        elements = make([]any, len(v))
        for i, s := range v {
            elements[i] = s
        }
    default:
        elements = []any{v}
    }

    var sb strings.Builder
    sb.WriteString(fmt.Sprintf("*%d\r\n", len(elements)))
    
    for _, element := range elements {
        switch e := element.(type) {
        case string:
            sb.WriteString(ToBulkString(e))
        case int:
            sb.WriteString(fmt.Sprintf(":%d\r\n", e))
        case bool:
            if e { 
                sb.WriteString(":1\r\n")
            } else { 
                sb.WriteString(":0\r\n") 
            }
        case []string:
            sb.WriteString(ToArray(e))
        case []any:   
            sb.WriteString(ToArray(e))
        default:
            sb.WriteString(ToBulkString(fmt.Sprint(e)))
        }
    }
    return sb.String()
}

func parseStreamID(id string) (int64, int64) {
    parts := strings.Split(id, "-")
    ms, _ := strconv.ParseInt(parts[0], 10, 64)
    seq, _ := strconv.ParseInt(parts[1], 10, 64)
    return ms, seq
}

func (m *MockConn) Write(b []byte) (int, error) {
    m.Buffer = append(m.Buffer, b...)
    return len(b), nil
}

func executeQueue(command string, parts []string, mock *MockConn, store *sync.Map, state *TransactionState) {
    switch command {
        case "SET", "GET":
		handleBaseCommands(command, parts, mock, store)

    case "INCR":
		handleTransactionCommands(command, parts, mock, store, state)

    case "WATCH", "UNWATCH":
        handleOptimisticLockingCommands(command, parts, mock, store, state)
	}
}