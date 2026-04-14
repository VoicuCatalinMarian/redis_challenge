package main

import (
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

func handleBaseCommands(command string, parts []string, conn net.Conn, store *sync.Map, state *TransactionState) {
	switch command {
	case "PING":
		conn.Write([]byte("+PONG\r\n"))

	case "ECHO":
		if len(parts) > 4 {
			message := parts[4]
			conn.Write([]byte(ToBulkString(message)))
		}

	case "SET":
		if len(parts) > 6 {
			key := parts[4]
			value := parts[6]

			if state.inTransaction {
				state.queue = append(state.queue, key)

				conn.Write([]byte("+QUEUED\r\n"))
				return
			}

			entry := ValueWithExpiry{Value: value, Type: "string"}

			if len(parts) > 10 {
				option := strings.ToUpper(parts[8])
				exp, err := strconv.Atoi(parts[10])
				if err == nil {
					switch option {
					case "PX":
						entry.ExpiresAt = time.Now().Add(time.Duration(exp) * time.Millisecond)
					case "EX":
						entry.ExpiresAt = time.Now().Add(time.Duration(exp) * time.Second)
					}
				}
			}

			store.Store(key, entry)
			conn.Write([]byte("+OK\r\n"))
		}

	case "GET":
		if len(parts) > 4 {
			key := parts[4]
			value, ok := store.Load(key)

			if !ok {
				conn.Write([]byte("$-1\r\n"))
			} else {
				entry := value.(ValueWithExpiry)

				if !entry.ExpiresAt.IsZero() && time.Now().After(entry.ExpiresAt) {
					store.Delete(key)
					conn.Write([]byte("$-1\r\n"))
				} else {
					valStr, isString := entry.Value.(string)
					if isString {
						conn.Write([]byte(ToBulkString(valStr)))
					} else {
						conn.Write([]byte("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"))
					}
				}
			}
		}
	}
}