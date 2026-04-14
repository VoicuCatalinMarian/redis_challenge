package main

import (
	"fmt"
	"net"
	"strconv"
	"sync"
)

func handleTransactionCommands(command string, parts []string, conn net.Conn, store *sync.Map, state *TransactionState) {
	switch command {
	case "INCR":
		if len(parts) > 4 {
			key := parts[4]

			if state.inTransaction {
				state.queue = append(state.queue, key)

				conn.Write([]byte("+QUEUED\r\n"))
				return
			}

			value, ok := store.Load(key)
			if !ok {
				store.Store(key, ValueWithExpiry{Value: "1", Type: "string"})
				conn.Write([]byte(":1\r\n"))
				return
			}

			entry := value.(ValueWithExpiry)
			num, err := strconv.Atoi(entry.Value.(string))
			if err != nil {
				conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
    			return
			}
			num++
			newVal := strconv.Itoa(num)
			store.Store(key, ValueWithExpiry{Value: newVal, Type: "string", ExpiresAt: entry.ExpiresAt})
			conn.Write([]byte(fmt.Sprintf(":%d\r\n", num)))
		}

	case "MULTI":
		if state.inTransaction {
			conn.Write([]byte("-ERR MULTI transaction already started\r\n"))
		} else {
			state.inTransaction = true
			state.queue = []string{}
			conn.Write([]byte("+OK\r\n"))
		}

	case "EXEC":
		if !state.inTransaction {
			conn.Write([]byte("-ERR EXEC without MULTI\r\n"))
			return
		}

		state.inTransaction = false
		defer func() { state.queue = []string{} }()

		if len(state.queue) == 0 {
			conn.Write([]byte("*0\r\n"))
			return
		}





	case "DISCARD":

	}
}