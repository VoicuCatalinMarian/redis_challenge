package main

import (
	"net"
	"sync"
	"strconv"
)

func handleTransactionCommands(command string, parts []string, conn net.Conn, store *sync.Map) {
	switch command {
	case "INCR":
		if len(parts) > 6 {
			key := parts[4]

			value, ok := store.Load(key)
			if !ok {
				store.Store(key, 1)
				conn.Write([]byte(":1\r\n"))
				return
			}

			entry := value.(ValueWithExpiry)
			num, err := strconv.Atoi(entry.Value.(string))
			if err != nil {
				conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
    			return
			}
			store.Store(key, strconv.Itoa(num + 1))
			conn.Write([]byte("+OK\r\n"))
		}

	case "MULTI":

	case "EXEC":

	case "DISCARD":

	}
}