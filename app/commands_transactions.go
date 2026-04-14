package main

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
)

func handleTransactionCommands(command string, parts []string, conn net.Conn, store *sync.Map, state *TransactionState) {
	switch command {
	case "INCR":
		if len(parts) > 4 {
			key := parts[4]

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
			state.queue = [][]string{}
			conn.Write([]byte("+OK\r\n"))
		}

	case "EXEC":
		if !state.inTransaction {
			conn.Write([]byte("-ERR EXEC without MULTI\r\n"))
			return
		}

		state.inTransaction = false
		queue := state.queue
		defer func() { state.queue = [][]string{} }()

		if len(state.queue) == 0 {
			conn.Write([]byte("*0\r\n"))
			return
		}

		var response []byte
		response = append(response, []byte(fmt.Sprintf("*%d\r\n", len(queue)))...)

		for _, cmd := range queue {
			mock := &MockConn{}
			cmdName := strings.ToUpper(cmd[2])

			executeQueue(cmdName, cmd, mock, store, state)

			response = append(response, mock.Buffer...)
		}

		conn.Write(response)


	case "DISCARD":
		if !state.inTransaction {
			conn.Write([]byte("-ERR DISCARD without MULTI\r\n"))
			return
		}

		state.inTransaction = false
		state.queue = make([][]string, 0)

		conn.Write([]byte("+OK\r\n"))
	}
}